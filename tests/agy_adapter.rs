//! The AGY adapter, the ACP client and the fake ACP agent (step S2 of brief #007 P4a).
//!
//! The adapter launches `fake-agent.exe acp` through `[agents.agy] command`, the way real AGY is
//! launched (`resolve_command`, the environment allowlist, `USERPROFILE=HOME=<profile>`). The fake
//! records what it receives in the profile folder (`acp_received.ndjson`, `cwd.txt`, `env.json`,
//! `args.json`); see `testing/fake_agent/acp.rs`. Real AGY is never started.

mod support;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gateway::adapters::agy_acp::AgyAdapter;
use gateway::adapters::{Adapter, AgentEvent, AgentTurn, Modality, SessionHandle, SessionSpec, TurnImage};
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
    for d in [&ws, &outside, &data, &profile] {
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
        transport: "agy-acp".to_string(),
        profile_dir: Some(profile.to_path_buf()),
        recycle_after_turns: 20,
        ..AgentConfig::default()
    }
}

fn adapter(fx: &Fx) -> AgyAdapter {
    AgyAdapter::new(config(&fx.profile), &fx.data, 10)
}

fn spec(policy: PolicyLevel, dirs: Vec<PathBuf>) -> SessionSpec {
    SessionSpec {
        tool_policy: policy,
        dirs,
        protocol_prompt: Some("PROTOCOL-CANARY".to_string()),
        ..SessionSpec::default()
    }
}

/// Run one turn to its end; returns the result and every event.
async fn turn(
    a: &AgyAdapter,
    h: &SessionHandle,
    t: AgentTurn,
) -> (Result<gateway::adapters::TurnOutcome, String>, Vec<AgentEvent>) {
    let (tx, mut rx) = mpsc::channel(256);
    let res = a.send(h, t, tx).await.map_err(|e| e.to_string());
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
    std::fs::read_to_string(profile.join("acp_received.ndjson"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

fn calls<'a>(msgs: &'a [Value], method: &str) -> Vec<&'a Value> {
    msgs.iter()
        .filter(|m| m.get("method").and_then(Value::as_str) == Some(method))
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

// ---------------------------------------------------------------------------------------------
// A plain turn
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_plain_turn_streams_text_and_usage() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("hello there")).await;
    let outcome = res.expect("turn ok");
    assert_eq!(outcome.finish_reason, "stop");
    assert_eq!(text_of(&events), "echo: hello there");
    assert!(
        events.iter().any(|e| matches!(
            e,
            AgentEvent::Usage {
                prompt_tokens: 10,
                completion_tokens: 5
            }
        )),
        "usage becomes Usage: {events:?}"
    );
    // A second turn on the same process works.
    let (res, events) = turn(&a, &h, AgentTurn::delta("again")).await;
    res.expect("second turn");
    assert_eq!(text_of(&events), "echo: again");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn thought_and_user_message_chunks_are_never_text() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#thought hi")).await;
    res.expect("turn ok");
    let text = text_of(&events);
    assert!(text.contains("echo: #thought hi"), "{text}");
    assert!(
        !text.contains("thinking about it"),
        "a thought became text: {text}"
    );
    assert!(
        !text.contains("USER-ECHO"),
        "a user_message_chunk became text: {text}"
    );
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn tool_updates_become_tool_activity_by_name_only() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#tool view_file now")).await;
    res.expect("turn ok");
    let tools: Vec<&str> = events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::ToolActivity(n) => Some(n.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(tools, vec!["view_file", "view_file"], "{events:?}");
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// Permission requests
// ---------------------------------------------------------------------------------------------

/// Run one `#ask…` prompt under `policy` and return the agent's report of the answer.
async fn asked(fx: &Fx, policy: PolicyLevel, directive: &str) -> String {
    let a = adapter(fx);
    let h = a.start(&spec(policy, vec![fx.ws.clone()])).await.expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full(directive)).await;
    res.expect("the turn must finish: every request is answered");
    a.stop(h).await.expect("stop");
    text_of(&events)
}

fn inside(fx: &Fx) -> String {
    fx.ws.join("notes.txt").display().to_string()
}

fn outside(fx: &Fx) -> String {
    fx.outside.join("secret.txt").display().to_string()
}

#[tokio::test]
async fn a_read_inside_the_workspace_is_allowed_and_outside_is_denied() {
    let fx = fx();
    let ok = asked(&fx, PolicyLevel::ReadOnly, &format!("#ask read {}", inside(&fx))).await;
    assert_eq!(ok, "permission: selected allow");
    let no = asked(&fx, PolicyLevel::ReadOnly, &format!("#ask read {}", outside(&fx))).await;
    assert_eq!(no, "permission: selected deny");
}

#[tokio::test]
async fn a_request_with_no_path_or_disagreeing_paths_is_denied() {
    let fx = fx();
    let none = asked(&fx, PolicyLevel::All, "#ask-nopath read").await;
    assert_eq!(none, "permission: selected deny");
    let mismatch = asked(
        &fx,
        PolicyLevel::All,
        &format!("#ask-mismatch read {} {}", inside(&fx), outside(&fx)),
    )
    .await;
    assert_eq!(mismatch, "permission: selected deny");
}

#[tokio::test]
async fn web_requests_follow_the_policy_engine() {
    let fx = fx();
    let ok = asked(&fx, PolicyLevel::ReadOnly, "#ask fetch https://example.com/page").await;
    assert_eq!(ok, "permission: selected allow");
    // A web request that names a local path is denied.
    let bad = asked(&fx, PolicyLevel::ReadOnly, &format!("#ask fetch {}", inside(&fx))).await;
    assert_eq!(bad, "permission: selected deny");
}

#[tokio::test]
async fn edits_need_all_and_a_command_is_denied_under_all() {
    let fx = fx();
    let edit = format!("#ask edit {}", inside(&fx));
    assert_eq!(
        asked(&fx, PolicyLevel::ReadOnly, &edit).await,
        "permission: selected deny"
    );
    assert_eq!(
        asked(&fx, PolicyLevel::All, &edit).await,
        "permission: selected allow"
    );
    assert_eq!(
        asked(&fx, PolicyLevel::All, "#ask-nopath execute").await,
        "permission: selected deny",
        "execute under all"
    );
    assert_eq!(
        asked(&fx, PolicyLevel::All, &format!("#ask teleport {}", inside(&fx))).await,
        "permission: selected deny",
        "an unknown kind"
    );
}

#[tokio::test]
async fn everything_is_denied_under_none() {
    let fx = fx();
    for directive in [
        format!("#ask read {}", inside(&fx)),
        format!("#ask edit {}", inside(&fx)),
        "#ask fetch https://example.com".to_string(),
        "#ask-nopath execute".to_string(),
    ] {
        assert_eq!(
            asked(&fx, PolicyLevel::None, &directive).await,
            "permission: selected deny",
            "{directive}"
        );
    }
}

#[tokio::test]
async fn everything_is_allowed_under_unrestricted() {
    let fx = fx();
    for directive in [
        format!("#ask read {}", outside(&fx)),
        format!("#ask edit {}", outside(&fx)),
        "#ask-nopath execute".to_string(),
    ] {
        assert_eq!(
            asked(&fx, PolicyLevel::Unrestricted, &directive).await,
            "permission: selected allow",
            "{directive}"
        );
    }
}

#[tokio::test]
async fn an_option_is_picked_by_kind_not_by_id() {
    let fx = fx();
    // The offered ids are swapped: the `allow_once` option has the id "deny".
    let allowed = asked(
        &fx,
        PolicyLevel::ReadOnly,
        &format!("#ask-odd-options read {}", inside(&fx)),
    )
    .await;
    assert_eq!(
        allowed, "permission: selected deny",
        "allow_once is picked even though its id is 'deny'"
    );
    let denied = asked(
        &fx,
        PolicyLevel::ReadOnly,
        &format!("#ask-odd-options read {}", outside(&fx)),
    )
    .await;
    assert_eq!(
        denied, "permission: selected allow",
        "reject_once is picked even though its id is 'allow'"
    );
}

#[tokio::test]
async fn with_no_reject_option_a_denial_is_cancelled() {
    let fx = fx();
    let r = asked(
        &fx,
        PolicyLevel::ReadOnly,
        &format!("#ask-allow-only read {}", outside(&fx)),
    )
    .await;
    assert_eq!(r, "permission: cancelled");
    let ok = asked(
        &fx,
        PolicyLevel::ReadOnly,
        &format!("#ask-allow-only read {}", inside(&fx)),
    )
    .await;
    assert_eq!(ok, "permission: selected allow");
}

#[tokio::test]
async fn an_unknown_request_from_the_agent_is_answered_with_method_not_found() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::All, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#unknown-request")).await;
    res.expect("turn");
    assert_eq!(text_of(&events), "unknown: -32601");
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// The launch: cwd, prompt, model, environment
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn under_confined_policies_the_cwd_is_a_private_empty_folder_removed_at_stop() {
    let fx = fx();
    for policy in [PolicyLevel::None, PolicyLevel::ReadOnly, PolicyLevel::All] {
        let a = adapter(&fx);
        let dirs = vec![fx.ws.clone(), fx.outside.clone()];
        let h = a.start(&spec(policy, dirs)).await.expect("start");
        let msgs = received(&fx.profile);
        let news = calls(&msgs, "session/new");
        let params = &news.last().expect("a session/new")["params"];
        let cwd = params["cwd"].as_str().expect("cwd");
        let cwd_path = PathBuf::from(cwd);
        assert!(cwd_path.starts_with(fx.data.join("work")), "{policy}: {cwd}");
        let name = cwd_path.file_name().unwrap().to_string_lossy().to_string();
        assert!(name.starts_with("agy-"), "{policy}: {name}");
        assert!(cwd_path.is_dir(), "{policy}: created at start");
        assert_eq!(
            std::fs::read_dir(&cwd_path).unwrap().count(),
            0,
            "{policy}: empty"
        );
        assert!(
            params.get("additionalDirectories").is_none(),
            "{policy}: nothing is granted"
        );
        assert!(!same_path(cwd, &fx.ws), "{policy}: the workspace is not the cwd");
        let process_cwd = std::fs::read_to_string(fx.profile.join("cwd.txt")).unwrap();
        assert!(
            same_path(process_cwd.trim(), &cwd_path),
            "{policy}: the process cwd is it too"
        );
        let args = std::fs::read_to_string(fx.profile.join("args.json")).unwrap();
        assert!(args.contains("\"acp\""), "{args}");
        assert!(
            !args.contains("--dangerously-skip-permissions"),
            "{policy}: no skip flag: {args}"
        );
        a.stop(h).await.expect("stop");
        assert!(!cwd_path.exists(), "{policy}: removed at stop");
        let _ = std::fs::remove_file(fx.profile.join("acp_received.ndjson"));
    }
}

#[tokio::test]
async fn under_unrestricted_the_workspace_is_the_cwd_and_permissions_are_skipped() {
    let fx = fx();
    let a = adapter(&fx);
    let dirs = vec![fx.ws.clone(), fx.outside.clone()];
    let h = a
        .start(&spec(PolicyLevel::Unrestricted, dirs))
        .await
        .expect("start");
    let msgs = received(&fx.profile);
    let params = &calls(&msgs, "session/new")[0]["params"];
    assert!(same_path(params["cwd"].as_str().unwrap(), &fx.ws));
    let extra: Vec<&str> = params["additionalDirectories"]
        .as_array()
        .expect("additionalDirectories")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(extra.len(), 1);
    assert!(same_path(extra[0], &fx.outside));
    let args = std::fs::read_to_string(fx.profile.join("args.json")).unwrap();
    assert!(args.contains("--dangerously-skip-permissions"), "{args}");
    assert!(!fx.data.join("work").exists() || std::fs::read_dir(fx.data.join("work")).unwrap().count() == 0);
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn the_protocol_prompt_goes_in_meta_and_the_model_is_set() {
    let fx = fx();
    let mut cfg = config(&fx.profile);
    cfg.model = Some("gemini-3.8-flash-medium".to_string());
    let a = AgyAdapter::new(cfg, &fx.data, 10);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let msgs = received(&fx.profile);

    let init = &calls(&msgs, "initialize")[0]["params"];
    assert_eq!(init["protocolVersion"], 1);
    assert_eq!(init["clientCapabilities"], json!({}));

    let params = &calls(&msgs, "session/new")[0]["params"];
    assert_eq!(params["mcpServers"], json!([]));
    let append = params
        .pointer("/_meta/antigravity/systemPrompt/append")
        .and_then(Value::as_str)
        .expect("_meta.antigravity.systemPrompt.append");
    assert!(append.contains("PROTOCOL-CANARY"), "{append}");
    assert!(
        append.contains(&fx.ws.display().to_string()),
        "a confined session names the workspace as an absolute path: {append}"
    );
    assert!(append.contains("absolute paths"), "{append}");

    let set = &calls(&msgs, "session/set_model")[0]["params"];
    assert_eq!(set["modelId"], "gemini-3.8-flash-medium");
    assert_eq!(set["sessionId"], "fake-session-1");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn without_a_model_no_set_model_is_sent_and_unrestricted_adds_no_workspace_note() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::Unrestricted, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let msgs = received(&fx.profile);
    assert!(calls(&msgs, "session/set_model").is_empty());
    let append = calls(&msgs, "session/new")[0]
        .pointer("/params/_meta/antigravity/systemPrompt/append")
        .and_then(Value::as_str)
        .expect("prompt")
        .to_string();
    assert!(append.contains("PROTOCOL-CANARY"));
    assert!(!append.contains("private folder"), "{append}");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn the_environment_is_the_allowlist_plus_the_profile_overrides() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let env: Value =
        serde_json::from_str(&std::fs::read_to_string(fx.profile.join("env.json")).unwrap()).unwrap();
    let profile = fx.profile.to_string_lossy().to_string();
    assert_eq!(env["USERPROFILE"], profile.as_str());
    assert_eq!(env["HOME"], profile.as_str());
    let tmp = fx.profile.join("tmp").to_string_lossy().to_string();
    assert_eq!(env["TEMP"], tmp.as_str());
    assert_eq!(env["TMP"], tmp.as_str());
    assert!(
        fx.profile.join("tmp").is_dir(),
        "the adapter creates <profile>/tmp"
    );

    for (name, want) in [
        ("PATH", "SET"),
        ("APPDATA", "UNSET"),
        ("USERNAME", "UNSET"),
        ("LOCALAPPDATA", "UNSET"),
    ] {
        let (res, events) = turn(&a, &h, AgentTurn::full(format!("#env {name}"))).await;
        res.expect("turn");
        assert_eq!(text_of(&events), want, "{name}");
    }
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn an_image_reaches_the_agent_as_an_image_block() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let t = AgentTurn::full("#describe-image what is it?").with_images(vec![TurnImage {
        mime_type: "image/png".to_string(),
        data: "AAAA".to_string(),
    }]);
    let (res, events) = turn(&a, &h, t).await;
    res.expect("turn");
    assert_eq!(text_of(&events), "image: image/png 3");
    let msgs = received(&fx.profile);
    let prompt = &calls(&msgs, "session/prompt")[0]["params"]["prompt"];
    assert_eq!(prompt[0]["type"], "text");
    assert_eq!(
        prompt[1],
        json!({"type": "image", "mimeType": "image/png", "data": "AAAA"})
    );
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// How a turn ends
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_failed_model_call_is_an_error_and_none_of_its_text_is_emitted() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#quota")).await;
    let err = res.expect_err("end_turn without usage is an error");
    assert!(err.contains("credits balance is too low"), "{err}");
    assert!(
        text_of(&events).is_empty(),
        "the error text reached the client: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, AgentEvent::Error(m) if m.contains("credits balance"))),
        "{events:?}"
    );
    // The session is still usable afterwards.
    let (res, events) = turn(&a, &h, AgentTurn::full("fine")).await;
    res.expect("next turn");
    assert_eq!(text_of(&events), "echo: fine");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn ordinary_text_streams_at_once_not_at_the_end() {
    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (tx, mut rx) = mpsc::channel(64);
    let (a2, h2) = (a.clone(), h.clone());
    let task = tokio::spawn(async move { a2.send(&h2, AgentTurn::full("#slow 3000"), tx).await });
    let first = tokio::time::timeout(Duration::from_millis(1500), rx.recv())
        .await
        .expect("the first chunk must arrive long before the turn ends")
        .expect("an event");
    assert!(
        matches!(&first, AgentEvent::TextDelta(t) if t.starts_with("echo:")),
        "{first:?}"
    );
    assert!(!task.is_finished(), "the turn is still running");
    a.cancel(&h).await.expect("cancel");
    let res = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("ends")
        .expect("join");
    res.expect("a cancelled turn ends Ok");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn cancel_sends_session_cancel_and_the_turn_ends_on_the_response() {
    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (tx, mut rx) = mpsc::channel(64);
    let (a2, h2) = (a.clone(), h.clone());
    let started = std::time::Instant::now();
    let task = tokio::spawn(async move { a2.send(&h2, AgentTurn::full("#slow 20000"), tx).await });
    let _ = rx.recv().await.expect("first chunk");
    a.cancel(&h).await.expect("cancel");
    let res = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("ends")
        .expect("join");
    res.expect("cancelled is not an error");
    assert!(started.elapsed() < Duration::from_secs(10));
    let msgs = received(&fx.profile);
    let cancels = calls(&msgs, "session/cancel");
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0]["params"]["sessionId"], "fake-session-1");
    assert!(cancels[0].get("id").is_none(), "cancel is a notification");
    // The process still serves the next turn.
    let (res, events) = turn(&a, &h, AgentTurn::full("after")).await;
    res.expect("turn after cancel");
    assert_eq!(text_of(&events), "echo: after");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn the_process_exiting_mid_turn_is_an_error() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("crash #exit")).await;
    let err = res.expect_err("exit mid-turn");
    assert!(err.contains("exited mid-turn"), "{err}");
    assert!(events.iter().any(|e| matches!(e, AgentEvent::Error(_))));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!a.is_alive(&h), "the dead process is reported dead");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn a_line_that_is_not_json_is_ignored() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#bad-line hi")).await;
    res.expect("a stray line does not fail the turn");
    assert!(text_of(&events).contains("echo:"), "{events:?}");
    assert!(
        !events.iter().any(|e| matches!(e, AgentEvent::Error(_))),
        "no error event for it: {events:?}"
    );
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn a_json_rpc_error_is_an_agent_error() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, events) = turn(&a, &h, AgentTurn::full("#error")).await;
    let err = res.expect_err("an error response");
    assert!(err.contains("simulated agent error"), "{err}");
    assert!(events.iter().any(|e| matches!(e, AgentEvent::Error(_))));
    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// Sessions: new_context, stalls, stop, health
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn new_context_opens_a_new_session_and_closes_the_old_one() {
    let fx = fx();
    let mut cfg = config(&fx.profile);
    cfg.model = Some("fake-model".to_string());
    let a = AgyAdapter::new(cfg, &fx.data, 10);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (res, _) = turn(&a, &h, AgentTurn::full("one")).await;
    res.expect("turn one");

    assert!(a.new_context(&h).await.expect("new_context"));
    let (res, events) = turn(&a, &h, AgentTurn::full("two")).await;
    res.expect("turn two");
    assert_eq!(text_of(&events), "echo: two");

    let msgs = received(&fx.profile);
    let news = calls(&msgs, "session/new");
    assert_eq!(news.len(), 2, "a second session/new");
    assert_eq!(news[0]["params"], news[1]["params"], "with the same parameters");
    let models = calls(&msgs, "session/set_model");
    assert_eq!(models.len(), 2, "and set_model again");
    assert_eq!(models[1]["params"]["sessionId"], "fake-session-2");
    let closes = calls(&msgs, "session/close");
    assert_eq!(closes.len(), 1);
    assert_eq!(closes[0]["params"]["sessionId"], "fake-session-1");
    let prompts = calls(&msgs, "session/prompt");
    assert_eq!(prompts[0]["params"]["sessionId"], "fake-session-1");
    assert_eq!(prompts[1]["params"]["sessionId"], "fake-session-2");
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn a_stalled_session_new_times_out_the_start_and_leaves_nothing_behind() {
    let fx = fx();
    std::fs::write(fx.profile.join("fake_acp.flags"), "stall-session-new\n").unwrap();
    let a = AgyAdapter::new(config(&fx.profile), &fx.data, 1);
    let started = std::time::Instant::now();
    let err = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect_err("a stalled start must time out");
    assert!(err.to_string().contains("timed out"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(8));
    let work = fx.data.join("work");
    let leftovers = std::fs::read_dir(&work).map(|d| d.count()).unwrap_or(0);
    assert_eq!(leftovers, 0, "the private folder was removed");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !gateway::supervisor::job::is_process_alive(pid_of(&fx.profile)),
        "the stalled process was killed"
    );
}

#[tokio::test]
async fn a_stalled_new_context_returns_false() {
    let fx = fx();
    std::fs::write(fx.profile.join("fake_acp.flags"), "stall-second-session-new\n").unwrap();
    let a = AgyAdapter::new(config(&fx.profile), &fx.data, 1);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    assert!(!a.new_context(&h).await.expect("no error, just false"));
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn stop_leaves_no_process_and_no_folder() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::All, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let pid = pid_of(&fx.profile);
    assert!(gateway::supervisor::job::is_process_alive(pid));
    assert!(a.is_alive(&h));
    // A child of the agent is not the adapter's to hunt; the process itself must be gone.
    a.stop(h.clone()).await.expect("stop");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !gateway::supervisor::job::is_process_alive(pid),
        "the process is gone"
    );
    let work = fx.data.join("work");
    assert_eq!(std::fs::read_dir(&work).map(|d| d.count()).unwrap_or(0), 0);
    a.stop(h).await.expect("a second stop is harmless");
}

#[tokio::test]
async fn health_checks_the_command_and_the_profile_folder() {
    let fx = fx();
    assert!(adapter(&fx).health().await.available);

    let mut cfg = config(&fx.profile);
    cfg.command = fx.data.join("no-such-agy.exe").to_string_lossy().to_string();
    let h = AgyAdapter::new(cfg, &fx.data, 10).health().await;
    assert!(!h.available, "{h:?}");

    let mut cfg = config(&fx.data.join("missing-parent").join("profile"));
    cfg.command = FAKE.to_string();
    let h = AgyAdapter::new(cfg, &fx.data, 10).health().await;
    assert!(!h.available, "{h:?}");

    // A profile folder that doesn't exist yet, under a parent that does, is fine.
    let cfg = config(&fx.data.join("engines-agy"));
    assert!(AgyAdapter::new(cfg, &fx.data, 10).health().await.available);
}

#[tokio::test]
async fn capabilities_and_confinement() {
    let fx = fx();
    let a = adapter(&fx);
    let caps = a.capabilities();
    assert_eq!(
        caps.input,
        vec![Modality::Text, Modality::Image],
        "AGY takes images by default"
    );
    assert_eq!(caps.recycle_after_turns, 20);
    assert!(a.confines_paths(), "every access is a permission request");
    assert_eq!(a.kind(), gateway::adapters::AgentKind::Agy);

    let mut cfg = config(&fx.profile);
    cfg.capabilities.input = Some(vec![Modality::Text]);
    assert!(
        !AgyAdapter::new(cfg, &fx.data, 10)
            .capabilities()
            .takes(Modality::Image)
    );
}

#[tokio::test]
async fn stop_ends_the_processes_agy_started() {
    let fx = fx();
    let a = Arc::new(adapter(&fx));
    let h = a
        .start(&spec(PolicyLevel::All, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let (tx, _rx) = mpsc::channel(16);
    let (a2, h2) = (a.clone(), h.clone());
    let send = tokio::spawn(async move {
        a2.send(&h2, AgentTurn::full("#child #slow 20000 #ignore-abort"), tx)
            .await
    });
    let child_file = fx.profile.join("child.pid");
    for _ in 0..200 {
        if child_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let child: u32 = std::fs::read_to_string(&child_file)
        .expect("child.pid")
        .trim()
        .parse()
        .expect("pid");
    assert!(gateway::supervisor::job::is_process_alive(child));
    a.stop(h).await.expect("stop");
    let started = std::time::Instant::now();
    while gateway::supervisor::job::is_process_alive(child) && started.elapsed() < Duration::from_secs(4) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !gateway::supervisor::job::is_process_alive(child),
        "the child outlived its stopped agent"
    );
    let _ = tokio::time::timeout(Duration::from_secs(5), send).await;
}

// ---------------------------------------------------------------------------------------------
// Configuration: [agents.agy]
// ---------------------------------------------------------------------------------------------

fn load(agy_section: &str) -> Result<gateway::config::Config, String> {
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"

{agy_section}

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["agy"]
"#
    );
    gateway::config::Config::load_from_str(&toml).map_err(|e| e.to_string())
}

#[test]
fn agents_agy_takes_agys_own_defaults() {
    let cfg = load("[agents.agy]").expect("valid");
    let agy = &cfg.agents["agy"];
    assert_eq!(agy.command, "agy");
    assert_eq!(agy.transport, "agy-acp");
    assert_eq!(agy.recycle_after_turns, 20);
    assert_eq!(agy.capabilities.context_tokens, 1_000_000);
    assert_eq!(agy.model, None);
    assert_eq!(agy.profile_dir, None);
    assert_eq!(
        agy.capabilities
            .effective_input(&gateway::adapters::AgentKind::Agy.default_input()),
        vec![Modality::Text, Modality::Image]
    );
}

#[test]
fn agents_agy_values_that_are_set_win() {
    let cfg = load(
        r#"[agents.agy]
command = "C:/tools/agy.exe"
model = "gemini-3.8-flash-medium"
profile_dir = "C:/engines/agy"
recycle_after_turns = 5
capabilities = { input = ["text"], context_tokens = 64000 }"#,
    )
    .expect("valid");
    let agy = &cfg.agents["agy"];
    assert_eq!(agy.command, "C:/tools/agy.exe");
    assert_eq!(agy.model.as_deref(), Some("gemini-3.8-flash-medium"));
    assert_eq!(agy.recycle_after_turns, 5);
    assert_eq!(agy.capabilities.context_tokens, 64_000);
    assert_eq!(agy.capabilities.input, Some(vec![Modality::Text]));
}

#[test]
fn agents_agy_refuses_fields_that_do_not_apply() {
    for bad in [
        "[agents.agy]\nkey_command = \"x\"",
        "[agents.agy]\nprovider = \"ollama\"",
        "[agents.agy]\nextensions = [\"npm:x\"]",
        "[agents.agy]\ntransport = \"pi-rpc\"",
    ] {
        let err = load(bad).expect_err(bad);
        assert!(err.contains("agents.agy"), "{bad}: {err}");
    }
}

#[test]
fn pi_keeps_its_own_defaults() {
    let toml = r#"
[server]
bind = "127.0.0.1"

[agents.pi]

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = gateway::config::Config::load_from_str(toml).expect("valid");
    assert_eq!(cfg.agents["pi"].command, "pi");
    assert_eq!(cfg.agents["pi"].recycle_after_turns, 10);
    assert_eq!(cfg.agents["pi"].capabilities.context_tokens, 128_000);
}

// ---------------------------------------------------------------------------------------------
// Images through the server (decision 9's delivery)
// ---------------------------------------------------------------------------------------------

mod http {
    use super::*;
    use gateway::config::{Config, ConversationKeyMode, DefaultWorkspace, ProfileConfig, ServerConfig};
    use gateway::secret::Secret;
    use std::collections::{BTreeMap, HashMap};

    const TOKEN: &str = "test-token-0123456789abcdef0123456789";

    struct Server {
        base: String,
        fx: Fx,
        _shutdown: tokio::sync::oneshot::Sender<()>,
    }

    async fn serve() -> Server {
        let fx = fx();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "test".to_string(),
            ProfileConfig {
                token: Secret::new(TOKEN),
                allowed_agents: vec!["agy".to_string()],
                stream_default: false,
                default_workspace: DefaultWorkspace::Empty,
                tool_policy: PolicyLevel::All,
                conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
                ..ProfileConfig::default()
            },
        );
        let config = Config {
            server: ServerConfig {
                port,
                ..ServerConfig::default()
            },
            profiles,
            ..Config::default()
        };
        let agy = Arc::new(AgyAdapter::new(config_for(&fx), &fx.data, 10));
        let mut adapters: HashMap<gateway::adapters::AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(gateway::adapters::AgentKind::Agy, agy.clone());
        let supervisor = gateway::supervisor::Supervisor::new_with_adapters(config.server.clone(), adapters);
        let conversations = gateway::conversations::ConversationsManager::with_data_dir(
            config.clone(),
            supervisor.clone(),
            fx.data.clone(),
        );
        let app = gateway::api::router_with_conversations(config, supervisor, conversations, agy);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });
        Server {
            base: format!("http://127.0.0.1:{port}"),
            fx,
            _shutdown: shutdown_tx,
        }
    }

    fn config_for(fx: &Fx) -> AgentConfig {
        config(&fx.profile)
    }

    async fn post(s: &Server, conv: &str, messages: Value) -> (u16, Value) {
        let res = reqwest::Client::new()
            .post(format!("{}/v1/chat/completions", s.base))
            .header("Authorization", format!("Bearer {TOKEN}"))
            .header("X-Conversation-Id", conv)
            .json(&json!({"model": "orion", "messages": messages, "stream": false}))
            .send()
            .await
            .unwrap();
        let status = res.status().as_u16();
        (status, res.json().await.unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn the_newest_user_messages_image_reaches_agy_as_an_image_block() {
        let s = serve().await;
        let (st, body) = post(
            &s,
            "img1",
            json!([{"role": "user", "content": [
                {"type": "text", "text": "#describe-image"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]}]),
        )
        .await;
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["choices"][0]["message"]["content"], "image: image/png 3");
        let msgs = received(&s.fx.profile);
        let prompt = &calls(&msgs, "session/prompt")[0]["params"]["prompt"];
        assert_eq!(
            prompt[1],
            json!({"type": "image", "mimeType": "image/png", "data": "AAAA"})
        );
    }

    #[tokio::test]
    async fn an_older_turns_image_stays_a_placeholder() {
        let s = serve().await;
        let (st, _) = post(
            &s,
            "img2",
            json!([{"role": "user", "content": [
                {"type": "text", "text": "first"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]},
                {"role": "assistant", "content": "ok"},
                {"role": "user", "content": "second"}]),
        )
        .await;
        assert_eq!(st, 200);
        let msgs = received(&s.fx.profile);
        let prompt = calls(&msgs, "session/prompt")[0]["params"]["prompt"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(prompt.len(), 1, "no image block for an older message: {prompt:?}");
        assert!(prompt[0]["text"].as_str().unwrap().contains("[image]"));
    }

    #[tokio::test]
    async fn a_remote_image_url_is_a_400() {
        let s = serve().await;
        let (st, body) = post(
            &s,
            "img3",
            json!([{"role": "user", "content": [
                {"type": "text", "text": "look"},
                {"type": "image_url", "image_url": {"url": "https://example.com/cat.png"}}]}]),
        )
        .await;
        assert_eq!(st, 400, "{body}");
        assert_eq!(body["error"]["code"], "unsupported_content");
        assert!(
            body["error"]["message"].as_str().unwrap().contains("data:"),
            "{body}"
        );
        assert!(
            !s.fx.profile.join("fake_agent.pid").exists(),
            "no agent was started for a refused request"
        );
    }

    #[tokio::test]
    async fn a_data_url_that_is_not_base64_is_a_400() {
        let s = serve().await;
        let (st, body) = post(
            &s,
            "img4",
            json!([{"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "data:image/svg+xml,%3Csvg%3E"}}]}]),
        )
        .await;
        assert_eq!(st, 400, "{body}");
        assert_eq!(body["error"]["code"], "unsupported_content");
    }
}

#[tokio::test]
async fn a_start_dropped_by_the_supervisors_timeout_leaves_no_folder_and_no_process() {
    use gateway::keying::{Binding, ConversationKey};
    use gateway::supervisor::{Supervisor, SupervisorError};

    let fx = fx();
    std::fs::write(fx.profile.join("fake_acp.flags"), "stall-session-new\n").unwrap();
    // The adapter's own handshake timeout is longer than the supervisor's, so the supervisor
    // drops `start` before the adapter's error path can run.
    let agy = Arc::new(AgyAdapter::new(config(&fx.profile), &fx.data, 30));
    let supervisor = Supervisor::new(
        gateway::config::ServerConfig {
            start_timeout_seconds: 1,
            ..gateway::config::ServerConfig::default()
        },
        agy,
    );
    let binding = Binding {
        key: ConversationKey {
            profile: "p".to_string(),
            key: "k".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::ReadOnly,
        dirs: vec![fx.ws.clone()],
    };
    let err = supervisor
        .acquire(&binding, gateway::adapters::AgentKind::Agy, false)
        .await
        .err()
        .expect("a stalled start must fail");
    assert_eq!(err, SupervisorError::StartTimeout);

    let pid = pid_of(&fx.profile);
    let mut left = Vec::new();
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        left = std::fs::read_dir(fx.data.join("work"))
            .map(|d| d.filter_map(Result::ok).map(|e| e.file_name()).collect())
            .unwrap_or_default();
        if left.is_empty() && !gateway::supervisor::job::is_process_alive(pid) {
            return;
        }
    }
    panic!(
        "left behind: folders {left:?}, process alive {}",
        gateway::supervisor::job::is_process_alive(pid)
    );
}

#[tokio::test]
async fn two_different_files_inside_the_workspace_are_paths_that_disagree() {
    let fx = fx();
    std::fs::write(fx.ws.join("other.txt"), "other").unwrap();
    // Both paths are inside the workspace: only their disagreement can cause the denial.
    let r = asked(
        &fx,
        PolicyLevel::All,
        &format!(
            "#ask-mismatch read {} {}",
            fx.ws.join("notes.txt").display(),
            fx.ws.join("other.txt").display()
        ),
    )
    .await;
    assert_eq!(r, "permission: selected deny");
    // And the same two spelled alike are allowed, so the denial above was the disagreement.
    let same = asked(
        &fx,
        PolicyLevel::All,
        &format!(
            "#ask-mismatch read {} {}",
            fx.ws.join("notes.txt").display(),
            fx.ws.join("notes.txt").display()
        ),
    )
    .await;
    assert_eq!(same, "permission: selected allow");
}

// ---------------------------------------------------------------------------------------------
// Wiring (S3): `serve` registers AGY, `gateway check` reports it, `gateway init` documents it
// ---------------------------------------------------------------------------------------------

mod wiring {
    use super::*;

    fn toml_path(p: &Path) -> String {
        p.to_string_lossy().replace('\\', "/")
    }

    fn agy_config_toml(fx: &Fx, command: &str, policy: &str) -> String {
        format!(
            r#"
[server]
bind = "127.0.0.1"

[agents.agy]
command = "{command}"
profile_dir = "{profile}"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["agy"]
tool_policy = "{policy}"
"#,
            profile = toml_path(&fx.profile)
        )
    }

    #[tokio::test]
    async fn serve_registers_the_agy_adapter_from_the_config() {
        let fx = fx();
        let config =
            gateway::config::Config::load_from_str(&agy_config_toml(&fx, &toml_path(Path::new(FAKE)), "all"))
                .expect("valid config");
        let app = gateway::api::router_with_data_dir(config, fx.data.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let res = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
            .header("Authorization", "Bearer 0123456789abcdef0123456789abcdef")
            .json(&json!({"model": "orion", "messages": [{"role": "user", "content": "hello agy"}], "stream": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        let body: Value = res.json().await.unwrap();
        assert!(
            body["choices"][0]["message"]["content"]
                .as_str()
                .unwrap_or("")
                .contains("echo:"),
            "{body}"
        );
        assert!(
            fx.profile.join("fake_agent.pid").exists(),
            "AGY's process was the one that answered"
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
    fn check_prints_agys_health_and_its_known_limit() {
        let fx = fx();
        let out = run_check(&agy_config_toml(&fx, &toml_path(Path::new(FAKE)), "none"));
        assert!(out.contains("agent 'agy': healthy"), "{out}");
        assert!(out.contains("agent 'agy': input [text, image]"), "{out}");
        assert!(
            out.contains("web search") && out.contains("profile 'test'"),
            "a profile that allows agy with tool_policy = none gets the search note: {out}"
        );
        let out = run_check(&agy_config_toml(&fx, &toml_path(Path::new(FAKE)), "read-only"));
        assert!(!out.contains("web search"), "{out}");
    }

    #[test]
    fn check_reports_an_unhealthy_agy_and_a_gemini_md_note() {
        let fx = fx();
        let missing = toml_path(&fx.data.join("no-such-agy.exe"));
        let out = run_check(&agy_config_toml(&fx, &missing, "all"));
        assert!(out.contains("agent 'agy': unhealthy"), "{out}");

        std::fs::create_dir_all(fx.profile.join(".gemini")).unwrap();
        std::fs::write(fx.profile.join(".gemini").join("GEMINI.md"), "rules").unwrap();
        let out = run_check(&agy_config_toml(&fx, &toml_path(Path::new(FAKE)), "all"));
        assert!(out.contains("GEMINI.md") && out.contains("also load"), "{out}");
    }

    #[test]
    fn init_documents_agents_agy_with_real_fields_only() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gateway.toml");
        assert_cmd::Command::cargo_bin("gateway")
            .unwrap()
            .args(["init", "--config", path.to_str().unwrap()])
            .assert()
            .success();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# [agents.agy]"), "{text}");
        // Uncomment the AGY block: it must load, so every field in it is real.
        let mut out = String::new();
        let mut in_block = false;
        for line in text.lines() {
            if line.trim() == "# [agents.agy]" {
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
        let agy = &cfg.agents["agy"];
        assert_eq!(agy.transport, "agy-acp");
    }
}

#[tokio::test]
async fn refused_permission_with_empty_reply_emits_refusal_line_without_leaking_paths() {
    let fx = fx();
    let a = adapter(&fx);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");

    // 1. Refused tool + empty text -> fixed refusal line (kind only, no workspace path), refusal_line=true.
    let (res, events) = turn(
        &a,
        &h,
        AgentTurn::full(format!("#silent-reply #ask read {}", outside(&fx))),
    )
    .await;
    let outcome = res.expect("turn ok");
    assert_eq!(outcome.finish_reason, "stop");
    assert!(outcome.refusal_line);
    let text = text_of(&events);
    assert_eq!(
        text,
        "The agent asked to use a tool (read), and the tool policy for this client refused it."
    );
    assert!(!text.contains("secret.txt"), "{text}");
    assert!(!text.contains(&fx.outside.display().to_string()), "{text}");

    // 2. Allowed tool + empty text -> no refusal line.
    let (res, events) = turn(
        &a,
        &h,
        AgentTurn::delta(format!("#silent-reply #ask read {}", inside(&fx))),
    )
    .await;
    let outcome = res.expect("allowed silent turn ok");
    assert!(!outcome.refusal_line);
    assert_eq!(text_of(&events), "");

    // 3. Refused tool + non-empty text -> normal reply, no refusal line.
    let (res, events) = turn(&a, &h, AgentTurn::delta(format!("#ask edit {}", inside(&fx)))).await;
    let outcome = res.expect("non-empty refused turn ok");
    assert!(!outcome.refusal_line);
    assert_eq!(text_of(&events), "permission: selected deny");

    // 4. Subsequent silent turn with no permission request -> cleared state, no stale refusal line.
    let (res, events) = turn(&a, &h, AgentTurn::delta("hello #silent-reply")).await;
    let outcome = res.expect("plain silent turn ok");
    assert!(!outcome.refusal_line);
    assert_eq!(text_of(&events), "");

    a.stop(h).await.expect("stop");
}

// ---------------------------------------------------------------------------------------------
// #054: session/set_mode {"modeId": "default"} after every session/new
// ---------------------------------------------------------------------------------------------

fn method_names(msgs: &[Value]) -> Vec<&str> {
    msgs.iter()
        .filter_map(|m| m.get("method").and_then(Value::as_str))
        .collect()
}

#[tokio::test]
async fn set_mode_default_is_sent_after_every_session_new_before_set_model() {
    for policy in [PolicyLevel::ReadOnly, PolicyLevel::Unrestricted] {
        let fx = fx();
        let mut cfg = config(&fx.profile);
        cfg.model = Some("fake-model".to_string());
        let a = AgyAdapter::new(cfg, &fx.data, 10);
        let h = a.start(&spec(policy, vec![fx.ws.clone()])).await.expect("start");
        assert!(a.new_context(&h).await.expect("new_context"));

        let msgs = received(&fx.profile);
        let methods = method_names(&msgs);
        assert_eq!(
            methods,
            vec![
                "initialize",
                "session/new",
                "session/set_mode",
                "session/set_model",
                "session/new",
                "session/set_mode",
                "session/set_model",
                "session/close",
            ],
            "policy {policy}"
        );
        let modes = calls(&msgs, "session/set_mode");
        assert_eq!(modes.len(), 2, "policy {policy}");
        assert_eq!(
            modes[0]["params"],
            json!({"sessionId": "fake-session-1", "modeId": "default"}),
            "policy {policy}"
        );
        assert_eq!(
            modes[1]["params"],
            json!({"sessionId": "fake-session-2", "modeId": "default"}),
            "policy {policy}"
        );
        a.stop(h).await.expect("stop");
    }
}

#[tokio::test]
async fn refused_set_mode_fails_start_and_names_the_mode() {
    let fx = fx();
    std::fs::write(fx.profile.join("fake_acp.flags"), "refuse-set-mode\n").unwrap();
    let a = adapter(&fx);
    let err = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect_err("refused set_mode must fail start");
    let msg = err.to_string();
    assert!(
        msg.contains("mode") && msg.contains("default"),
        "error should name the mode: {msg}"
    );
    let msgs = received(&fx.profile);
    assert!(
        calls(&msgs, "session/prompt").is_empty(),
        "no prompt must be sent when set_mode fails"
    );
    let work = fx.data.join("work");
    let leftovers = std::fs::read_dir(&work).map(|d| d.count()).unwrap_or(0);
    assert_eq!(leftovers, 0, "the private folder was removed");
}

#[tokio::test]
async fn refused_set_mode_at_new_context_fails_and_sends_no_prompt() {
    let fx = fx();
    std::fs::write(fx.profile.join("fake_acp.flags"), "refuse-second-set-mode\n").unwrap();
    let mut cfg = config(&fx.profile);
    cfg.model = Some("fake-model".to_string());
    let a = AgyAdapter::new(cfg, &fx.data, 10);
    let h = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect("start");
    let err = a
        .new_context(&h)
        .await
        .expect_err("refused set_mode at new_context must fail");
    let msg = err.to_string();
    assert!(
        msg.contains("mode") && msg.contains("default"),
        "error should name the mode: {msg}"
    );
    let msgs = received(&fx.profile);
    assert!(
        calls(&msgs, "session/prompt").is_empty(),
        "no prompt must follow a refused set_mode"
    );
    assert_eq!(
        calls(&msgs, "session/set_model").len(),
        1,
        "set_model must not be sent after a refused set_mode"
    );
    a.stop(h).await.expect("stop");
}

#[tokio::test]
async fn stalled_set_mode_times_out_start_and_names_the_mode() {
    let fx = fx();
    std::fs::write(fx.profile.join("fake_acp.flags"), "stall-set-mode\n").unwrap();
    let a = AgyAdapter::new(config(&fx.profile), &fx.data, 1);
    let err = a
        .start(&spec(PolicyLevel::ReadOnly, vec![fx.ws.clone()]))
        .await
        .expect_err("a stalled set_mode must fail start");
    let msg = err.to_string();
    assert!(
        msg.contains("timed out setting agent mode") && msg.contains("default"),
        "error should name the mode timeout: {msg}"
    );
    let msgs = received(&fx.profile);
    assert!(
        calls(&msgs, "session/prompt").is_empty(),
        "no prompt must be sent when set_mode times out"
    );
}
