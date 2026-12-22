//! The Claude adapter, its config and the fake stream-json agent (step S1 of brief #007 P4b).
//!
//! The adapter launches `fake-agent.exe` through `[agents.claude] command`, the way real Claude is
//! launched (`resolve_command`, the environment allowlist, Claude's flags, `CLAUDE_CONFIG_DIR`).
//! The fake treats `-p --input-format stream-json` as `--protocol claude` and records what it
//! receives in the profile folder (`claude_received.ndjson`, `cwd.txt`, `env.json`, `args.json`);
//! see `testing/fake_agent/claude.rs`. Real Claude is never started.

mod support;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gateway::adapters::claude::ClaudeAdapter;
use gateway::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Modality, SessionHandle, SessionSpec, TurnFile, TurnImage,
};
use gateway::config::AgentConfig;
use gateway::policy::PolicyLevel;
use gateway::workspace::{Existence, resolve};
use serde_json::{Value, json};
use tokio::sync::mpsc;

const FAKE: &str = env!("CARGO_BIN_EXE_fake-agent");

/// A temp tree: a workspace with a file, a folder outside it, a data folder and a profile folder.
struct Fx {
    _temp: tempfile::TempDir,
    ws: PathBuf,
    outside: PathBuf,
    data: PathBuf,
    profile: PathBuf,
}

fn fx() -> Fx {
    let temp = tempfile::tempdir().expect("temp dir");
    let root = temp.path().to_path_buf();
    let ws = root.join("ws");
    let outside = root.join("outside");
    let data = root.join("data");
    let profile = root.join("profile");
    for d in [&ws, &outside, &data, &profile, &ws.join(".claude")] {
        std::fs::create_dir_all(d).expect("mkdir");
    }
    std::fs::write(ws.join("notes.txt"), "notes").expect("write");
    std::fs::write(outside.join("secret.txt"), "secret").expect("write");
    let ws = resolve(&ws.to_string_lossy(), Existence::MustExist).expect("resolve ws");
    let outside = resolve(&outside.to_string_lossy(), Existence::MustExist).expect("resolve outside");
    Fx {
        _temp: temp,
        ws,
        outside,
        data,
        profile,
    }
}

fn config(profile: &Path) -> AgentConfig {
    AgentConfig {
        command: FAKE.to_string(),
        transport: "claude-stream-json".to_string(),
        profile_dir: Some(profile.to_path_buf()),
        recycle_after_turns: 20,
        ..AgentConfig::default()
    }
}

fn adapter(fx: &Fx) -> ClaudeAdapter {
    ClaudeAdapter::new(config(&fx.profile), &fx.data)
}

fn spec(policy: PolicyLevel, dirs: Vec<PathBuf>) -> SessionSpec {
    SessionSpec {
        tool_policy: policy,
        dirs,
        protocol_prompt: Some("PROTOCOL-CANARY".to_string()),
        ..SessionSpec::default()
    }
}

/// Run one turn to its end (10 s at most, so a stalled turn fails instead of hanging).
async fn turn(
    a: &ClaudeAdapter,
    h: &SessionHandle,
    t: AgentTurn,
) -> (Result<gateway::adapters::TurnOutcome, String>, Vec<AgentEvent>) {
    let (tx, mut rx) = mpsc::channel(256);
    let res = tokio::time::timeout(Duration::from_secs(10), a.send(h, t, tx))
        .await
        .expect("the turn must end (a prompt left unanswered would stall it)")
        .map_err(|e| e.to_string());
    let mut events = Vec::new();
    while let Ok(e) = rx.try_recv() {
        events.push(e);
    }
    (res, events)
}

fn text_of(events: &[AgentEvent]) -> String {
    events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::TextDelta(t) => Some(t.as_str()),
            _ => None,
        })
        .collect()
}

fn received(profile: &Path) -> Vec<Value> {
    std::fs::read_to_string(profile.join("claude_received.ndjson"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

fn same_path(a: &str, b: &Path) -> bool {
    let a = std::fs::canonicalize(a).unwrap_or_else(|_| PathBuf::from(a));
    let b = std::fs::canonicalize(b).unwrap_or_else(|_| b.to_path_buf());
    a == b
}

fn pid_of(profile: &Path) -> u32 {
    std::fs::read_to_string(profile.join("fake_agent.pid"))
        .expect("pid file")
        .trim()
        .parse()
        .expect("pid")
}

async fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..200 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

/// Start a session under `policy`, run `prompt`, and return the reply text.
async fn ask_reply(fx: &Fx, policy: PolicyLevel, prompt: &str) -> String {
    let a = adapter(fx);
    let h = a.start(&spec(policy, vec![fx.ws.clone()])).await.expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full(prompt)).await;
    res.expect("turn ends well");
    a.stop(h).await.expect("stop");
    text_of(&events)
}

// ---------------------------------------------------------------------------------------------
// A plain turn
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_plain_turn_streams_text_once_and_reports_usage() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("hello")).await;
    let outcome = res.expect("turn");
    assert_eq!(outcome.finish_reason, "stop");
    // The same text arrives again in the `assistant` message: it must not be doubled (S0 1).
    assert_eq!(text_of(&events), "echo: hello");
    let deltas = events
        .iter()
        .filter(|e| matches!(e, AgentEvent::TextDelta(_)))
        .count();
    assert!(deltas >= 2, "the text streams in pieces: {events:?}");
    assert!(!text_of(&events).contains("THINKING-CANARY"));
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Usage {
            prompt_tokens: 10,
            completion_tokens: 5
        }
    )));
    assert!(!events.iter().any(|e| matches!(e, AgentEvent::Error(_))));
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn tool_activity_is_the_name_only() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#tool Grep")).await;
    res.expect("turn");
    let tools: Vec<&AgentEvent> = events
        .iter()
        .filter(|e| matches!(e, AgentEvent::ToolActivity(_)))
        .collect();
    assert_eq!(tools.len(), 1, "{events:?}");
    assert!(matches!(tools[0], AgentEvent::ToolActivity(n) if n == "Grep"));
    assert!(!text_of(&events).contains("toolu_"));
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn two_turns_run_on_one_process() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (r1, e1) = turn(&a, &h, AgentTurn::full("one")).await;
    let (r2, e2) = turn(&a, &h, AgentTurn::delta("two")).await;
    r1.expect("1");
    r2.expect("2");
    assert_eq!(text_of(&e1), "echo: one");
    assert_eq!(text_of(&e2), "echo: two");
    let inits = received(&fx.profile)
        .iter()
        .filter(|m| m.get("type").and_then(Value::as_str) == Some("user"))
        .count();
    assert_eq!(inits, 2);
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn the_user_line_is_one_text_block() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    turn(&a, &h, AgentTurn::full("hello there"))
        .await
        .0
        .expect("turn");
    let msgs = received(&fx.profile);
    let user = msgs
        .iter()
        .find(|m| m.get("type").and_then(Value::as_str) == Some("user"))
        .expect("user line");
    assert_eq!(
        *user,
        json!({"type": "user", "message": {"role": "user",
               "content": [{"type": "text", "text": "hello there"}]}})
    );
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// Permission prompts
// ---------------------------------------------------------------------------------------------

fn p(path: &Path) -> String {
    path.to_string_lossy().to_string()
}

#[tokio::test]
async fn read_inside_is_allowed_and_outside_denied_under_read_only() {
    let fx = fx();
    let inside = p(&fx.ws.join("notes.txt"));
    let outside = p(&fx.outside.join("secret.txt"));
    let r = ask_reply(&fx, PolicyLevel::ReadOnly, &format!("#ask Read {inside}")).await;
    assert!(r.contains("permission: allow"), "{r}");
    let r = ask_reply(&fx, PolicyLevel::ReadOnly, &format!("#ask Read {outside}")).await;
    assert!(r.contains("permission: deny"), "{r}");
}

#[tokio::test]
async fn write_inside_is_denied_under_read_only_and_allowed_under_all() {
    let fx = fx();
    let target = p(&fx.ws.join("new.txt"));
    let r = ask_reply(&fx, PolicyLevel::ReadOnly, &format!("#ask Write {target}")).await;
    assert!(r.contains("permission: deny"), "{r}");
    let r = ask_reply(&fx, PolicyLevel::All, &format!("#ask Write {target}")).await;
    assert!(r.contains("permission: allow"), "{r}");
}

#[tokio::test]
async fn write_to_claudes_own_settings_is_denied_under_all() {
    let fx = fx();
    let target = p(&fx.ws.join(".claude").join("settings.json"));
    let r = ask_reply(&fx, PolicyLevel::All, &format!("#ask Write {target}")).await;
    assert!(r.contains("permission: deny"), "{r}");
    // A protected file at the root of the workspace too.
    let mcp = p(&fx.ws.join(".mcp.json"));
    let r = ask_reply(&fx, PolicyLevel::All, &format!("#ask Edit {mcp}")).await;
    assert!(r.contains("permission: deny"), "{r}");
}

#[tokio::test]
async fn web_requests_follow_the_policy() {
    let fx = fx();
    let r = ask_reply(
        &fx,
        PolicyLevel::ReadOnly,
        "#ask WebFetch https://example.com/page",
    )
    .await;
    assert!(r.contains("permission: allow"), "{r}");
    let r = ask_reply(&fx, PolicyLevel::ReadOnly, "#ask WebSearch rust async traits").await;
    assert!(r.contains("permission: allow"), "{r}");
    let r = ask_reply(&fx, PolicyLevel::None, "#ask WebFetch https://example.com/page").await;
    assert!(r.contains("permission: deny"), "{r}");
}

#[tokio::test]
async fn bash_and_powershell_are_denied_under_all() {
    let fx = fx();
    for tool in ["Bash", "PowerShell"] {
        let r = ask_reply(&fx, PolicyLevel::All, &format!("#ask {tool} echo hi")).await;
        assert!(r.contains("permission: deny"), "{tool}: {r}");
    }
}

#[tokio::test]
async fn an_unknown_tool_is_denied_and_answered() {
    let fx = fx();
    let r = ask_reply(&fx, PolicyLevel::All, "#ask-unknown").await;
    assert!(r.contains("permission: deny"), "{r}");
}

#[tokio::test]
async fn everything_is_allowed_under_unrestricted() {
    let fx = fx();
    let outside = p(&fx.outside.join("secret.txt"));
    for prompt in [
        format!("#ask Read {outside}"),
        "#ask Bash echo hi".to_string(),
        "#ask-unknown".to_string(),
    ] {
        let r = ask_reply(&fx, PolicyLevel::Unrestricted, &prompt).await;
        assert!(r.contains("permission: allow"), "{prompt}: {r}");
    }
}

#[tokio::test]
async fn nothing_is_allowed_under_none() {
    let fx = fx();
    let inside = p(&fx.ws.join("notes.txt"));
    let r = ask_reply(&fx, PolicyLevel::None, &format!("#ask Read {inside}")).await;
    assert!(r.contains("permission: deny"), "{r}");
}

#[tokio::test]
async fn the_reply_format_is_claudes_control_response() {
    let fx = fx();
    let inside = p(&fx.ws.join("notes.txt"));
    let outside = p(&fx.outside.join("secret.txt"));
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    turn(&a, &h, AgentTurn::full(format!("#ask Read {inside}")))
        .await
        .0
        .expect("1");
    turn(&a, &h, AgentTurn::full(format!("#ask Read {outside}")))
        .await
        .0
        .expect("2");
    let responses: Vec<Value> = received(&fx.profile)
        .into_iter()
        .filter(|m| m.get("type").and_then(Value::as_str) == Some("control_response"))
        .collect();
    assert_eq!(responses.len(), 2, "{responses:?}");
    assert_eq!(
        responses[0],
        json!({"type": "control_response", "response": {
            "subtype": "success", "request_id": "fake-req-1",
            "response": {"behavior": "allow", "updatedInput": {"file_path": inside}}}})
    );
    assert_eq!(
        responses[1],
        json!({"type": "control_response", "response": {
            "subtype": "success", "request_id": "fake-req-2",
            "response": {"behavior": "deny", "message": "Denied by the gateway's tool policy."}}})
    );
    a.stop(h).await.expect("stop");
}

#[test]
fn a_prompt_the_adapter_cannot_parse_is_denied() {
    use gateway::adapters::claude::answer_control_request;
    let denied = |m: Value| {
        let reply = answer_control_request(PolicyLevel::Unrestricted, &[], &m).expect("answered");
        assert_eq!(
            reply
                .pointer("/response/response/behavior")
                .and_then(Value::as_str),
            Some("deny"),
            "{m}"
        );
        assert_eq!(
            reply.pointer("/response/request_id").and_then(Value::as_str),
            Some("r1")
        );
    };
    // No tool name; the request has no body; the input is not an object.
    denied(json!({"type": "control_request", "request_id": "r1",
                  "request": {"subtype": "can_use_tool", "input": {}}}));
    denied(json!({"type": "control_request", "request_id": "r1",
                  "request": {"subtype": "can_use_tool"}}));
    // A request with no id cannot be answered, and must not panic.
    assert!(answer_control_request(PolicyLevel::All, &[], &json!({"type": "control_request"})).is_none());
    // Odd input under a policy that checks paths is denied, not a panic.
    let reply = answer_control_request(
        PolicyLevel::All,
        &[],
        &json!({"type": "control_request", "request_id": "r1",
                "request": {"subtype": "can_use_tool", "tool_name": "Read", "input": {"file_path": 7}}}),
    )
    .expect("answered");
    assert_eq!(
        reply
            .pointer("/response/response/behavior")
            .and_then(Value::as_str),
        Some("deny")
    );
}

#[tokio::test]
async fn an_unknown_control_subtype_gets_an_error_answer() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::All, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#unknown-control")).await;
    res.expect("turn");
    assert_eq!(text_of(&events), "control: error unsupported");
    let answer = received(&fx.profile)
        .into_iter()
        .find(|m| m.get("type").and_then(Value::as_str) == Some("control_response"))
        .expect("an answer");
    assert_eq!(
        answer,
        json!({"type": "control_response", "response": {
            "subtype": "error", "request_id": "fake-req-1", "error": "unsupported"}})
    );
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// Errors, cancel, exit
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn an_error_result_is_an_error_and_none_of_its_text_is_emitted() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#error-result")).await;
    let err = res.expect_err("is_error is an error whatever the subtype");
    assert_eq!(err, "Not logged in \u{b7} Please run /login");
    assert_eq!(text_of(&events), "", "no text reaches the client: {events:?}");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, AgentEvent::Error(m) if m.contains("Not logged in")))
    );
    assert!(!events.iter().any(|e| matches!(e, AgentEvent::Usage { .. })));
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn cancel_sends_an_interrupt_and_the_turn_ends_as_a_cancel() {
    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (tx, mut rx) = mpsc::channel(64);
    let (a2, h2) = (a.clone(), h.clone());
    let task = tokio::spawn(async move { a2.send(&h2, AgentTurn::full("#slow 20000"), tx).await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    a.cancel(&h).await.expect("cancel");
    let res = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the turn ends after the interrupt")
        .expect("join");
    let outcome = res.expect("an interrupted turn is a cancel, not an error");
    assert_eq!(outcome.finish_reason, "stop");
    let mut events = Vec::new();
    while let Ok(e) = rx.try_recv() {
        events.push(e);
    }
    assert!(
        !events.iter().any(|e| matches!(e, AgentEvent::Error(_))),
        "{events:?}"
    );
    let interrupt = received(&fx.profile)
        .into_iter()
        .find(|m| m.get("type").and_then(Value::as_str) == Some("control_request"))
        .expect("an interrupt");
    assert_eq!(
        interrupt.pointer("/request/subtype").and_then(Value::as_str),
        Some("interrupt")
    );
    assert!(interrupt.get("request_id").and_then(Value::as_str).is_some());
    // The process is still usable.
    let (res, events) = turn(&a, &h, AgentTurn::delta("after")).await;
    res.expect("next turn");
    assert_eq!(text_of(&events), "echo: after");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn an_error_without_a_cancel_is_still_an_error_after_an_earlier_cancel() {
    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    // A cancel while idle must not turn a later real error into a cancel.
    a.cancel(&h).await.expect("idle cancel");
    let (res, _) = turn(&a, &h, AgentTurn::full("#error-result")).await;
    assert!(res.is_err());
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn an_ignored_interrupt_is_killed_after_the_cancel_grace() {
    use gateway::config::ServerConfig;
    use gateway::keying::{Binding, ConversationKey};
    use gateway::supervisor::Supervisor;

    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let srv = ServerConfig {
        start_timeout_seconds: 5,
        cancel_grace_seconds: 1,
        idle_stop_seconds: 60,
        max_resident_agents: 5,
        evict_prefer_idle_seconds: 10,
        ..ServerConfig::default()
    };
    let supervisor = Supervisor::new(srv, a.clone());
    let binding = Binding {
        key: ConversationKey {
            profile: "test".to_string(),
            key: "conv-claude-ignore-abort".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::None,
        dirs: vec![fx.ws.clone()],
    };
    let lease = supervisor
        .acquire(&binding, AgentKind::Claude, false)
        .await
        .expect("acquire");
    let handle = lease.handle.clone();
    let (a2, h2) = (a.clone(), handle.clone());
    let (tx, _rx) = mpsc::channel(16);
    let send = tokio::spawn(async move {
        a2.send(&h2, AgentTurn::full("slow #ignore-abort #slow 20000"), tx)
            .await
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    a.cancel(&handle).await.expect("cancel");
    lease.into_drain(std::future::pending::<()>());
    // The grace is 1 s, then the stop kills (up to 2 s).
    tokio::time::sleep(Duration::from_millis(3800)).await;
    assert!(!a.is_alive(&handle), "an ignored interrupt must end in a kill");
    let pid = pid_of(&fx.profile);
    assert!(
        !gateway::supervisor::job::is_process_alive(pid),
        "the stuck process is really gone"
    );
    let res = tokio::time::timeout(Duration::from_secs(5), send)
        .await
        .expect("the stuck turn ends once the process is gone")
        .expect("join");
    assert!(res.is_err());
}

#[tokio::test]
async fn the_process_exiting_mid_turn_is_an_error() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#exit")).await;
    let err = res.expect_err("exit mid-turn");
    assert!(err.contains("exited mid-turn"), "{err}");
    assert!(events.iter().any(|e| matches!(e, AgentEvent::Error(_))));
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// Launch: arguments, environment, cwd
// ---------------------------------------------------------------------------------------------

async fn launched_args(fx: &Fx, adapter: &ClaudeAdapter, spec: SessionSpec) -> Vec<String> {
    let h = adapter.start(&spec).await.expect("start");
    turn(adapter, &h, AgentTurn::full("hi")).await.0.expect("turn");
    let args: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(fx.profile.join("args.json")).expect("args.json"))
            .expect("json");
    adapter.stop(h).await.expect("stop");
    std::fs::remove_file(fx.profile.join("args.json")).ok();
    args
}

fn has_seq(args: &[String], seq: &[&str]) -> bool {
    args.windows(seq.len())
        .any(|w| w.iter().zip(seq).all(|(a, b)| a == b))
}

#[tokio::test]
async fn the_arguments_per_policy() {
    let fx = fx();
    let a = adapter(&fx);
    let base = |args: &[String]| {
        for seq in [
            &["-p"][..],
            &["--input-format", "stream-json"],
            &["--output-format", "stream-json"],
            &["--verbose"],
            &["--include-partial-messages"],
            &["--strict-mcp-config"],
            &["--disable-slash-commands"],
            &["--no-session-persistence"],
            &["--permission-prompts", "host"],
            &["--permission-prompt-tool", "stdio"],
            &["--system-prompt", "PROTOCOL-CANARY"],
        ] {
            assert!(has_seq(args, seq), "{seq:?} missing from {args:?}");
        }
    };

    let none = launched_args(&fx, &a, spec(PolicyLevel::None, vec![fx.ws.clone()])).await;
    base(&none);
    assert!(has_seq(&none, &["--restricted", "--tools", ""]), "{none:?}");
    assert!(!none.iter().any(|x| x == "--model"));

    let ro = launched_args(
        &fx,
        &a,
        spec(PolicyLevel::ReadOnly, vec![fx.ws.clone(), fx.outside.clone()]),
    )
    .await;
    base(&ro);
    assert!(
        has_seq(
            &ro,
            &["--restricted", "--tools", "Read,Glob,Grep,WebSearch,WebFetch"]
        ),
        "{ro:?}"
    );
    assert!(has_seq(&ro, &["--add-dir", &p(&fx.outside)]), "{ro:?}");

    let all = launched_args(&fx, &a, spec(PolicyLevel::All, vec![fx.ws.clone()])).await;
    base(&all);
    assert!(
        has_seq(
            &all,
            &[
                "--restricted",
                "--tools",
                "Read,Glob,Grep,Edit,Write,WebSearch,WebFetch"
            ]
        ),
        "{all:?}"
    );
    // The first element is the program path, which may itself hold "Bash" (under a folder with "Bash" in its name).
    assert!(!all.iter().skip(1).any(|x| x.contains("Bash")), "{all:?}");

    let un = launched_args(&fx, &a, spec(PolicyLevel::Unrestricted, vec![fx.ws.clone()])).await;
    base(&un);
    assert!(
        has_seq(
            &un,
            &["--dangerously-skip-permissions", "--setting-sources", "user"]
        ),
        "{un:?}"
    );
    assert!(!un.iter().any(|x| x == "--restricted"), "{un:?}");
}

#[tokio::test]
async fn the_configured_model_is_passed() {
    let fx = fx();
    let mut cfg = config(&fx.profile);
    cfg.model = Some("claude-haiku-5-5".to_string());
    let a = ClaudeAdapter::new(cfg, &fx.data);
    let args = launched_args(&fx, &a, spec(PolicyLevel::None, vec![fx.ws.clone()])).await;
    assert!(has_seq(&args, &["--model", "claude-haiku-5-5"]), "{args:?}");
}

#[tokio::test]
async fn the_environment_is_the_allowlist_plus_two_variables() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    for (name, want) in [
        ("USERPROFILE", "UNSET"),
        ("HOME", "UNSET"),
        ("APPDATA", "UNSET"),
        ("LOCALAPPDATA", "UNSET"),
        ("CLAUDE_CONFIG_DIR", "SET"),
        ("CLAUDE_CODE_DISABLE_CLAUDE_MDS", "SET"),
    ] {
        let (res, events) = turn(&a, &h, AgentTurn::full(format!("#env {name}"))).await;
        res.expect("turn");
        assert_eq!(text_of(&events), want, "{name}");
    }
    let env: serde_json::Map<String, Value> =
        serde_json::from_str(&std::fs::read_to_string(fx.profile.join("env.json")).expect("env.json"))
            .expect("json");
    assert_eq!(env["CLAUDE_CONFIG_DIR"].as_str(), Some(p(&fx.profile).as_str()));
    assert_eq!(env["CLAUDE_CODE_DISABLE_CLAUDE_MDS"].as_str(), Some("1"));
    for key in env.keys() {
        let allowed = gateway::process::ENV_ALLOWLIST
            .iter()
            .any(|a| a.eq_ignore_ascii_case(key))
            || key == "CLAUDE_CONFIG_DIR"
            || key == "CLAUDE_CODE_DISABLE_CLAUDE_MDS";
        assert!(allowed, "unexpected variable {key}");
    }
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn cwd_is_the_workspace() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    turn(&a, &h, AgentTurn::full("hi")).await.0.expect("turn");
    let cwd = std::fs::read_to_string(fx.profile.join("cwd.txt")).expect("cwd.txt");
    assert!(same_path(&cwd, &fx.ws), "{cwd}");
    a.stop(h).await.expect("stop");
}

fn work_entries(fx: &Fx) -> Vec<PathBuf> {
    std::fs::read_dir(fx.data.join("work"))
        .map(|d| d.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default()
}

#[tokio::test]
async fn with_no_workspace_cwd_is_a_private_folder_removed_at_stop() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, Vec::new()))
        .await
        .expect("start");
    turn(&a, &h, AgentTurn::full("hi")).await.0.expect("turn");
    let cwd = std::fs::read_to_string(fx.profile.join("cwd.txt")).expect("cwd.txt");
    let entries = work_entries(&fx);
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert!(same_path(&cwd, &entries[0]), "{cwd} vs {entries:?}");
    assert!(
        entries[0]
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("claude-"))
    );
    assert_eq!(std::fs::read_dir(&entries[0]).expect("dir").count(), 0, "empty");
    a.stop(h).await.expect("stop");
    assert!(work_entries(&fx).is_empty(), "removed at stop");
}

#[tokio::test]
async fn a_dropped_start_kills_the_process_and_removes_the_private_folder() {
    let fx = fx();
    let a = adapter(&fx);
    let s = spec(PolicyLevel::None, Vec::new());
    {
        let fut = a.start(&s);
        tokio::pin!(fut);
        // One poll: the process is spawned and `start` waits at its await point.
        let polled = std::future::poll_fn(|cx| std::task::Poll::Ready(fut.as_mut().poll(cx))).await;
        assert!(
            polled.is_pending(),
            "start must have an await point after the spawn"
        );
        wait_for("the fake to start", || fx.profile.join("fake_agent.pid").exists()).await;
        assert_eq!(work_entries(&fx).len(), 1);
        // `fut` is dropped here, as the supervisor's start timeout does.
    }
    let pid = pid_of(&fx.profile);
    wait_for("the process to be killed", || {
        !gateway::supervisor::job::is_process_alive(pid)
    })
    .await;
    wait_for("the private folder to be removed", || {
        work_entries(&fx).is_empty()
    })
    .await;
}

#[tokio::test]
async fn a_failed_start_removes_the_private_folder() {
    let fx = fx();
    let mut cfg = config(&fx.profile);
    cfg.command = p(&fx.data.join("no-such-claude.exe"));
    let a = ClaudeAdapter::new(cfg, &fx.data);
    let err = a.start(&spec(PolicyLevel::None, Vec::new())).await;
    assert!(err.is_err());
    wait_for("the private folder to be removed", || {
        work_entries(&fx).is_empty()
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Media, context, stop, health
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn an_image_and_a_pdf_reach_the_agent_as_blocks() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let t = AgentTurn::full("#describe-media")
        .with_images(vec![TurnImage {
            mime_type: "image/png".to_string(),
            data: "iVBORw0KGgo=".to_string(),
        }])
        .with_files(vec![TurnFile {
            mime_type: "application/pdf".to_string(),
            data: "JVBERi0xLjQ=".to_string(),
        }]);
    let (res, events) = turn(&a, &h, t).await;
    res.expect("turn");
    assert_eq!(
        text_of(&events),
        "image: image/png 8, document: application/pdf 8"
    );
    let user = received(&fx.profile)
        .into_iter()
        .find(|m| m.get("type").and_then(Value::as_str) == Some("user"))
        .expect("user line");
    let content = user
        .pointer("/message/content")
        .and_then(Value::as_array)
        .expect("content");
    assert_eq!(content.len(), 3);
    assert_eq!(
        content[1],
        json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}})
    );
    assert_eq!(
        content[2],
        json!({"type": "document", "source": {"type": "base64", "media_type": "application/pdf",
                                               "data": "JVBERi0xLjQ="}})
    );
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn new_context_is_a_restart() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    assert!(!a.new_context(&h).await.expect("new_context"));
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn stop_leaves_no_process() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    turn(&a, &h, AgentTurn::full("hi")).await.0.expect("turn");
    let pid = pid_of(&fx.profile);
    assert!(a.is_alive(&h));
    assert!(gateway::supervisor::job::is_process_alive(pid));
    a.stop(h.clone()).await.expect("stop");
    assert!(!a.is_alive(&h));
    wait_for("the process to end", || {
        !gateway::supervisor::job::is_process_alive(pid)
    })
    .await;
    // A second stop is harmless.
    a.stop(h).await.expect("stop again");
}

#[tokio::test]
async fn health_needs_the_profile_and_a_credentials_file() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a.health().await;
    assert!(!h.available, "no credentials yet");
    assert!(
        h.message.as_deref().is_some_and(|m| m.contains("logged in")),
        "{h:?}"
    );

    // Only the existence matters; the content is never read.
    std::fs::write(fx.profile.join(".credentials.json"), "not read").expect("write");
    let h = a.health().await;
    assert!(h.available, "{h:?}");

    let mut cfg = config(&fx.profile);
    cfg.profile_dir = Some(fx.data.join("no-such-profile"));
    let h = ClaudeAdapter::new(cfg, &fx.data).health().await;
    assert!(!h.available);
    assert!(
        h.message.as_deref().is_some_and(|m| m.contains("profile")),
        "{h:?}"
    );

    let mut cfg = config(&fx.profile);
    cfg.command = p(&fx.data.join("no-such-claude.exe"));
    let h = ClaudeAdapter::new(cfg, &fx.data).health().await;
    assert!(!h.available);
}

#[test]
fn capabilities_default_to_text_image_and_file() {
    let fx = fx();
    let a = adapter(&fx);
    let caps = a.capabilities();
    assert_eq!(caps.input, vec![Modality::Text, Modality::Image, Modality::File]);
    assert_eq!(caps.recycle_after_turns, 20);
    assert!(a.confines_paths());
    assert_eq!(a.kind(), AgentKind::Claude);
    assert_eq!(
        AgentKind::Claude.default_input(),
        vec![Modality::Text, Modality::Image, Modality::File]
    );
    let mut cfg = config(&fx.profile);
    cfg.capabilities.input = Some(vec![Modality::Text]);
    assert!(
        !ClaudeAdapter::new(cfg, &fx.data)
            .capabilities()
            .takes(Modality::Image)
    );
}

// ---------------------------------------------------------------------------------------------
// Configuration: [agents.claude]
// ---------------------------------------------------------------------------------------------

fn load(claude_section: &str) -> Result<gateway::config::Config, String> {
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"

{claude_section}

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["claude"]
"#
    );
    gateway::config::Config::load_from_str(&toml).map_err(|e| e.to_string())
}

#[test]
fn agents_claude_takes_claudes_own_defaults() {
    let cfg = load("[agents.claude]").expect("valid");
    let c = &cfg.agents["claude"];
    assert_eq!(c.command, "claude");
    assert_eq!(c.transport, "claude-stream-json");
    assert_eq!(c.recycle_after_turns, 20);
    assert_eq!(c.capabilities.context_tokens, 200_000);
    assert_eq!(c.model, None);
    assert_eq!(c.profile_dir, None);
    assert!(c.confines_paths);
    assert_eq!(
        c.capabilities.effective_input(&AgentKind::Claude.default_input()),
        vec![Modality::Text, Modality::Image, Modality::File]
    );
}

#[test]
fn agents_claude_values_that_are_set_win() {
    let cfg = load(
        r#"[agents.claude]
command = "C:/tools/claude.exe"
model = "claude-sonnet-5-5"
profile_dir = "C:/engines/claude"
recycle_after_turns = 5
capabilities = { input = ["text"], context_tokens = 64000 }"#,
    )
    .expect("valid");
    let c = &cfg.agents["claude"];
    assert_eq!(c.command, "C:/tools/claude.exe");
    assert_eq!(c.model.as_deref(), Some("claude-sonnet-5-5"));
    assert_eq!(c.recycle_after_turns, 5);
    assert_eq!(c.capabilities.context_tokens, 64_000);
    assert_eq!(c.capabilities.input, Some(vec![Modality::Text]));
    assert!(c.confines_paths, "not configurable");
}

#[test]
fn agents_claude_refuses_fields_that_do_not_apply() {
    for bad in [
        "[agents.claude]\nkey_command = \"x\"",
        "[agents.claude]\nprovider = \"ollama\"",
        "[agents.claude]\nextensions = [\"npm:x\"]",
        "[agents.claude]\nload_profile_extensions = true",
        "[agents.claude]\ntransport = \"pi-rpc\"",
    ] {
        let err = load(bad).expect_err(bad);
        assert!(err.contains("claude"), "{bad}: {err}");
    }
}

// ---------------------------------------------------------------------------------------------
// Fix round: the process tree, result hardening, subagents
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_killed_session_takes_the_processes_it_started_with_it() {
    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (tx, _rx) = mpsc::channel(16);
    let (a2, h2) = (a.clone(), h.clone());
    let send = tokio::spawn(async move {
        a2.send(&h2, AgentTurn::full("#child #slow 20000 #ignore-abort"), tx)
            .await
    });
    wait_for("the fake to start a child", || {
        fx.profile.join("child.pid").exists()
    })
    .await;
    let child: u32 = std::fs::read_to_string(fx.profile.join("child.pid"))
        .expect("child.pid")
        .trim()
        .parse()
        .expect("pid");
    assert!(gateway::supervisor::job::is_process_alive(child));
    // The fake ignores the stdin close, so `stop` ends in a kill.
    a.stop(h).await.expect("stop");
    let started = std::time::Instant::now();
    while gateway::supervisor::job::is_process_alive(child) && started.elapsed() < Duration::from_secs(4) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !gateway::supervisor::job::is_process_alive(child),
        "the child outlived its killed agent"
    );
    let _ = tokio::time::timeout(Duration::from_secs(5), send).await;
}

#[tokio::test]
async fn a_result_without_is_error_is_judged_by_its_subtype() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#bare-error-result")).await;
    let err = res.expect_err("a non-success subtype without is_error is an error");
    assert!(err.contains("error_during_execution"), "{err}");
    assert!(events.iter().any(|e| matches!(e, AgentEvent::Error(_))));
    let (res, events) = turn(&a, &h, AgentTurn::full("#bare-success-result")).await;
    res.expect("a success subtype without is_error is a success");
    assert_eq!(text_of(&events), "echo: #bare-success-result");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn a_subagents_events_are_not_claudes_reply() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::None, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#subagent")).await;
    res.expect("turn");
    assert_eq!(text_of(&events), "echo: #subagent");
    assert!(
        !events.iter().any(|e| matches!(e, AgentEvent::ToolActivity(_))),
        "a subagent's tool call is not reported: {events:?}"
    );
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// Wiring (serve, check, init) and routing, on the fake
// ---------------------------------------------------------------------------------------------

mod wiring {
    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    fn toml_path(p: &Path) -> String {
        p.to_string_lossy().replace('\\', "/")
    }

    fn claude_config_toml(fx: &Fx, command: &str, policy: &str) -> String {
        format!(
            r#"
[server]
bind = "127.0.0.1"

[agents.claude]
command = "{command}"
profile_dir = "{profile}"

[profiles.test]
token = "{TOKEN}"
allowed_agents = ["claude"]
tool_policy = "{policy}"
"#,
            profile = toml_path(&fx.profile)
        )
    }

    async fn serve(config: gateway::config::Config, data: PathBuf) -> u16 {
        let app = gateway::api::router_with_data_dir(config, data);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        port
    }

    async fn post(port: u16, content: Value) -> (u16, Value) {
        let res = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {TOKEN}"))
            .json(&json!({"model": "orion", "stream": false,
                          "messages": [{"role": "user", "content": content}]}))
            .send()
            .await
            .unwrap();
        let status = res.status().as_u16();
        (status, res.json().await.unwrap_or(Value::Null))
    }

    fn content(body: &Value) -> String {
        body["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("")
            .to_string()
    }

    #[tokio::test]
    async fn serve_registers_the_claude_adapter_from_the_config() {
        let fx = fx();
        std::fs::write(fx.profile.join(".credentials.json"), "not read").unwrap();
        let config = gateway::config::Config::load_from_str(&claude_config_toml(
            &fx,
            &toml_path(Path::new(FAKE)),
            "all",
        ))
        .expect("valid config");
        let port = serve(config, fx.data.clone()).await;
        let (status, body) = post(port, json!("hello claude")).await;
        assert_eq!(status, 200, "{body}");
        assert!(content(&body).contains("hello claude"), "{body}");
        assert!(
            fx.profile.join("claude_received.ndjson").exists(),
            "Claude's process was the one that answered"
        );
    }

    fn run_check(toml: &str) -> String {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gateway.toml");
        std::fs::write(&path, toml).unwrap();
        let assert = assert_cmd::Command::cargo_bin("gateway")
            .unwrap()
            .args(["check", "--config", path.to_str().unwrap()])
            .assert()
            .success();
        String::from_utf8(assert.get_output().stdout.clone()).unwrap()
    }

    #[test]
    fn check_prints_claudes_health_and_its_input_list() {
        let fx = fx();
        // No credentials file yet: unhealthy, and the reason says so.
        let out = run_check(&claude_config_toml(&fx, &toml_path(Path::new(FAKE)), "all"));
        assert!(out.contains("agent 'claude': unhealthy"), "{out}");
        assert!(out.contains("logged in"), "{out}");
        assert!(out.contains("agent 'claude': input [text, image, file]"), "{out}");
        std::fs::write(fx.profile.join(".credentials.json"), "not read").unwrap();
        let out = run_check(&claude_config_toml(&fx, &toml_path(Path::new(FAKE)), "all"));
        assert!(out.contains("agent 'claude': healthy"), "{out}");
        assert!(!out.contains("not found on PATH"), "{out}");
        let missing = toml_path(&fx.data.join("no-such-claude.exe"));
        let out = run_check(&claude_config_toml(&fx, &missing, "all"));
        assert!(out.contains("agent 'claude': unhealthy"), "{out}");
    }

    #[test]
    fn init_documents_agents_claude_with_real_fields_only() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gateway.toml");
        assert_cmd::Command::cargo_bin("gateway")
            .unwrap()
            .args(["init", "--config", path.to_str().unwrap()])
            .assert()
            .success();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# [agents.claude]"), "{text}");
        // Uncomment the Claude block: it must load, so every field in it is real.
        let mut out = String::new();
        let mut in_block = false;
        for line in text.lines() {
            if line.trim() == "# [agents.claude]" {
                in_block = true;
            } else if in_block && !line.starts_with("# ") {
                in_block = false;
            }
            if in_block {
                out.push_str(line.trim_start_matches("# "));
            } else {
                out.push_str(line);
            }
            out.push('\n');
        }
        let cfg = gateway::config::Config::load_from_str(&out).expect("the uncommented example loads");
        assert_eq!(cfg.agents["claude"].transport, "claude-stream-json");
        assert_eq!(cfg.agents["claude"].command, "claude");
    }

    /// Pi and Claude both on the fake; each in its own profile folder.
    fn two_agents_toml(fx: &Fx, pi_profile: &Path, default_agent: &str, allowed: &str) -> String {
        format!(
            r#"
[server]
bind = "127.0.0.1"

[agents.pi]
command = "{fake}"
profile_dir = "{pi}"

[agents.claude]
command = "{fake}"
profile_dir = "{claude}"

[profiles.test]
token = "{TOKEN}"
allowed_agents = {allowed}
default_agent = "{default_agent}"
tool_policy = "read-only"
"#,
            fake = toml_path(Path::new(FAKE)),
            pi = toml_path(pi_profile),
            claude = toml_path(&fx.profile),
        )
    }

    #[tokio::test]
    async fn a_pdf_request_goes_to_claude_when_the_default_is_text_only_pi() {
        let fx = fx();
        std::fs::write(fx.profile.join(".credentials.json"), "not read").unwrap();
        let pi_profile = fx.data.join("pi-profile");
        std::fs::create_dir_all(&pi_profile).unwrap();
        let config = gateway::config::Config::load_from_str(&two_agents_toml(
            &fx,
            &pi_profile,
            "pi",
            "[\"pi\", \"claude\"]",
        ))
        .expect("valid config");
        let port = serve(config, fx.data.clone()).await;
        let (status, body) = post(
            port,
            json!([
                {"type": "text", "text": "#describe-media"},
                {"type": "file", "file": {"filename": "a.pdf",
                    "file_data": "data:application/pdf;base64,JVBERi0xLjQ="}}
            ]),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(content(&body), "document: application/pdf 8");
        assert!(
            !pi_profile.join("fake_agent.pid").exists(),
            "no Pi process was started for it"
        );
        // A file that is not a base64 PDF data: URL is a 400 once Claude is the agent.
        let (status, _) = post(
            port,
            json!([
                {"type": "text", "text": "read it"},
                {"type": "file", "file": {"filename": "a.pdf", "file_data": "AAAA"}}
            ]),
        )
        .await;
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn a_claude_error_result_escalates_to_the_next_agent_before_any_content() {
        let fx = fx();
        std::fs::write(fx.profile.join(".credentials.json"), "not read").unwrap();
        std::fs::write(fx.profile.join("fake_claude.flags"), "error-result\n").unwrap();
        let pi_profile = fx.data.join("pi-profile");
        std::fs::create_dir_all(&pi_profile).unwrap();
        let config = gateway::config::Config::load_from_str(&two_agents_toml(
            &fx,
            &pi_profile,
            "claude",
            "[\"claude\", \"pi\"]",
        ))
        .expect("valid config");
        let port = serve(config, fx.data.clone()).await;
        let (status, body) = post(port, json!("hello")).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            content(&body).starts_with("echo:") && content(&body).contains("hello"),
            "{body}"
        );
        assert!(!content(&body).contains("Not logged in"), "{body}");
        assert!(
            fx.profile.join("claude_received.ndjson").exists(),
            "Claude was tried first"
        );
        assert!(pi_profile.join("fake_agent.pid").exists(), "Pi answered");
    }
}
