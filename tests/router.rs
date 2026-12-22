//! The router (`src/router.rs`), input modalities and the router's wiring into conversations.
//!
//! Part 1 is pure: `route` needs no processes. Part 2 covers the config (`capabilities.input`).
//! Part 3 runs a server with two fake agents (the in-process fake under the kinds `fake` and `pi`).

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use gateway::adapters::fake::FakeAdapter;
use gateway::adapters::{Adapter, AgentKind, Capabilities, Modality};
use gateway::config::{Config, ConversationKeyMode, DefaultWorkspace, ProfileConfig, ServerConfig};
use gateway::policy::PolicyLevel;
use gateway::router::{
    AgentView, Decider, DefaultDecider, HealthCache, NoAgentCause, RequestTraits, RouteInput,
    estimate_tokens, request_media, route,
};
use gateway::secret::Secret;
use serde_json::{Value, json};

// ---------------------------------------------------------------------------------------------
// Part 1: the pure router
// ---------------------------------------------------------------------------------------------

fn caps(input: &[Modality], context_tokens: usize) -> Capabilities {
    Capabilities {
        input: input.to_vec(),
        context_tokens,
        recycle_after_turns: usize::MAX,
    }
}

fn view(kind: AgentKind, input: &[Modality], context_tokens: usize, healthy: bool) -> AgentView {
    AgentView {
        kind,
        capabilities: caps(input, context_tokens),
        healthy,
        cooldown: None,
    }
}

/// Pi (text only), AGY (text and image) and Fake (everything), all healthy.
fn base_input() -> RouteInput {
    RouteInput {
        model_name: "orion".to_string(),
        allowed: vec![AgentKind::Pi, AgentKind::Agy, AgentKind::Fake],
        default_agent: None,
        override_kind: None,
        pin: None,
        traits: RequestTraits::default(),
        agents: vec![
            view(AgentKind::Pi, &[Modality::Text], 100_000, true),
            view(
                AgentKind::Agy,
                &[Modality::Text, Modality::Image],
                1_000_000,
                true,
            ),
            view(AgentKind::Fake, &Modality::ALL, 100_000, true),
        ],
    }
}

fn media(m: &[Modality]) -> RequestTraits {
    RequestTraits {
        media: m.iter().copied().collect(),
        estimated_tokens: 10,
    }
}

fn set_health(input: &mut RouteInput, kind: AgentKind, healthy: bool) {
    for a in &mut input.agents {
        if a.kind == kind {
            a.healthy = healthy;
        }
    }
}

#[test]
fn route_override_wins_over_pin_health_and_context() {
    let mut input = base_input();
    input.override_kind = Some(AgentKind::Pi);
    input.pin = Some(AgentKind::Agy);
    input.default_agent = Some(AgentKind::Agy);
    set_health(&mut input, AgentKind::Pi, false);
    input.traits.estimated_tokens = 500_000;
    let choice = route(&input, &DefaultDecider).expect("override chosen");
    assert_eq!(choice.kind, AgentKind::Pi);
    assert!(choice.moved_pin, "an override to another kind moves the pin");
    assert!(choice.reason.contains("override"), "reason: {}", choice.reason);
}

#[test]
fn route_override_equal_to_pin_does_not_move_it() {
    let mut input = base_input();
    input.override_kind = Some(AgentKind::Agy);
    input.pin = Some(AgentKind::Agy);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(!choice.moved_pin);
}

#[test]
fn route_override_not_allowed_is_ignored() {
    let mut input = base_input();
    input.allowed = vec![AgentKind::Pi, AgentKind::Agy];
    input.override_kind = Some(AgentKind::Fake);
    input.default_agent = Some(AgentKind::Agy);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(
        choice.kind,
        AgentKind::Agy,
        "an override the profile doesn't allow routes normally"
    );
}

#[test]
fn route_override_to_agent_without_the_media_is_refused_with_a_suggestion() {
    let mut input = base_input();
    input.override_kind = Some(AgentKind::Pi);
    input.traits = media(&[Modality::Image]);
    let err = route(&input, &DefaultDecider).expect_err("pi can't take images");
    assert_eq!(err.cause, NoAgentCause::UnsupportedMedia);
    assert!(
        err.reason.contains("orion/pi can't take image input"),
        "{}",
        err.reason
    );
    assert!(
        err.reason.contains("capabilities.input is [text]"),
        "{}",
        err.reason
    );
    assert!(err.reason.contains("Use orion/agy"), "{}", err.reason);
    assert!(
        err.reason.contains("or set capabilities.input for pi"),
        "{}",
        err.reason
    );
}

#[test]
fn route_pin_kept_when_it_passes_the_filter() {
    let mut input = base_input();
    input.pin = Some(AgentKind::Agy);
    input.default_agent = Some(AgentKind::Pi);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(!choice.moved_pin);
    assert_eq!(choice.reason, "pin kept: agy");
}

#[test]
fn route_pin_moved_for_media() {
    let mut input = base_input();
    input.pin = Some(AgentKind::Pi);
    input.traits = media(&[Modality::Image]);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(
        choice.kind,
        AgentKind::Agy,
        "the first survivor that takes images"
    );
    assert!(choice.moved_pin);
    assert!(
        choice.reason.contains("pin moved: pi can't take image"),
        "{}",
        choice.reason
    );
}

#[test]
fn route_pin_moved_for_context() {
    let mut input = base_input();
    input.pin = Some(AgentKind::Pi);
    input.traits.estimated_tokens = 200_000;
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(choice.moved_pin);
    assert!(choice.reason.contains("pin moved: pi"), "{}", choice.reason);
}

#[test]
fn route_pin_moved_for_health() {
    let mut input = base_input();
    input.pin = Some(AgentKind::Pi);
    set_health(&mut input, AgentKind::Pi, false);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(choice.moved_pin);
    assert!(choice.reason.contains("pi is unhealthy"), "{}", choice.reason);
}

#[test]
fn route_pin_no_longer_allowed_moves() {
    let mut input = base_input();
    input.allowed = vec![AgentKind::Agy];
    input.pin = Some(AgentKind::Pi);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(choice.moved_pin);
}

#[test]
fn route_default_chosen_with_no_pin() {
    let mut input = base_input();
    input.default_agent = Some(AgentKind::Agy);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(!choice.moved_pin, "no pin, nothing moved");
    assert!(choice.reason.contains("default"), "{}", choice.reason);
}

#[test]
fn route_first_survivor_when_default_is_filtered_out() {
    let mut input = base_input();
    input.default_agent = Some(AgentKind::Pi);
    set_health(&mut input, AgentKind::Pi, false);
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy, "first survivor in allowed order");
}

#[test]
fn route_first_survivor_when_no_default() {
    let input = base_input();
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Pi, "first allowed");
}

#[test]
fn route_no_survivor_is_unavailable() {
    let mut input = base_input();
    for k in [AgentKind::Pi, AgentKind::Agy, AgentKind::Fake] {
        set_health(&mut input, k, false);
    }
    let err = route(&input, &DefaultDecider).expect_err("nothing healthy");
    assert_eq!(err.cause, NoAgentCause::Unavailable);
    assert!(!err.reason.is_empty());
}

#[test]
fn route_request_too_big_for_every_agent_is_unavailable() {
    let mut input = base_input();
    input.traits.estimated_tokens = 5_000_000;
    let err = route(&input, &DefaultDecider).expect_err("too big for all");
    assert_eq!(err.cause, NoAgentCause::Unavailable);
}

#[test]
fn route_no_agent_takes_the_media_is_unsupported_content() {
    let mut input = base_input();
    input.allowed = vec![AgentKind::Pi];
    input.traits = media(&[Modality::Audio]);
    let err = route(&input, &DefaultDecider).expect_err("no audio anywhere");
    assert_eq!(err.cause, NoAgentCause::UnsupportedMedia);
    assert!(err.reason.contains("audio"), "{}", err.reason);
}

struct PickLast;
impl Decider for PickLast {
    fn decide(&self, candidates: &[AgentKind], _input: &RouteInput) -> Option<AgentKind> {
        candidates.last().cloned()
    }
}

struct PickStranger;
impl Decider for PickStranger {
    fn decide(&self, _candidates: &[AgentKind], _input: &RouteInput) -> Option<AgentKind> {
        Some(AgentKind::Claude)
    }
}

#[test]
fn route_decider_hook_chooses_among_the_survivors() {
    let mut input = base_input();
    input.default_agent = Some(AgentKind::Pi);
    let choice = route(&input, &PickLast).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy, "the decider beats default_agent");
}

#[test]
fn route_decider_cannot_choose_outside_the_survivors() {
    let mut input = base_input();
    input.default_agent = Some(AgentKind::Agy);
    let choice = route(&input, &PickStranger).unwrap();
    assert_eq!(
        choice.kind,
        AgentKind::Agy,
        "a pick that isn't a survivor is ignored"
    );
}

#[test]
fn route_decider_does_not_override_the_pin() {
    let mut input = base_input();
    input.pin = Some(AgentKind::Pi);
    let choice = route(&input, &PickLast).unwrap();
    assert_eq!(choice.kind, AgentKind::Pi);
}

#[test]
fn request_media_lists_the_newest_user_messages_media() {
    let messages = vec![
        json!({"role": "user", "content": [
            {"type": "text", "text": "old"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]}),
        json!({"role": "assistant", "content": "ok"}),
        json!({"role": "user", "content": [
            {"type": "text", "text": "new"},
            {"type": "input_audio", "input_audio": {"data": "AAAA", "format": "wav"}},
            {"type": "file", "file": {"file_data": "AAAA", "filename": "a.pdf"}}]}),
    ];
    let got = request_media(&messages);
    let want: BTreeSet<Modality> = [Modality::Audio, Modality::File].into_iter().collect();
    assert_eq!(got, want, "an old image is a placeholder, not media");
    assert!(request_media(&[json!({"role": "user", "content": "plain"})]).is_empty());
}

#[test]
fn estimate_tokens_counts_text_and_tools_not_media() {
    let big_image = "A".repeat(400_000);
    let messages = vec![
        json!({"role": "user", "content": "x".repeat(400)}),
        json!({"role": "user", "content": [
            {"type": "text", "text": "y".repeat(400)},
            {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{big_image}")}}]}),
    ];
    let raw = json!({"messages": messages, "tools": []});
    let est = estimate_tokens(&messages, &raw);
    assert_eq!(est, 200, "800 chars / 4");
    let with_tools = json!({"messages": messages, "tools": [
        {"type": "function", "function": {"name": "t", "parameters": {"type": "object", "x": "z".repeat(400)}}}]});
    assert!(
        estimate_tokens(&messages, &with_tools) > 200 + 90,
        "tool definitions count"
    );
}

#[test]
fn health_cache_unknown_reads_healthy_and_failure_is_immediate() {
    let cache = HealthCache::new();
    assert!(cache.is_healthy(&AgentKind::Pi), "unknown is healthy");
    assert!(!cache.is_fresh(&AgentKind::Pi));
    cache.set(&AgentKind::Pi, true);
    assert!(cache.is_fresh(&AgentKind::Pi));
    cache.mark_unhealthy(&AgentKind::Pi);
    assert!(!cache.is_healthy(&AgentKind::Pi));
    assert!(cache.is_healthy(&AgentKind::Agy), "other kinds are untouched");
}

#[test]
fn health_cache_entries_expire() {
    let cache = HealthCache::with_ttl(Duration::from_millis(50));
    cache.mark_unhealthy(&AgentKind::Pi);
    assert!(!cache.is_healthy(&AgentKind::Pi));
    std::thread::sleep(Duration::from_millis(150));
    assert!(!cache.is_fresh(&AgentKind::Pi));
    assert!(
        cache.is_healthy(&AgentKind::Pi),
        "an expired entry reads healthy until refreshed"
    );
}

// ---------------------------------------------------------------------------------------------
// Part 2: configuration
// ---------------------------------------------------------------------------------------------

fn load_agent_caps(caps_toml: &str) -> Result<gateway::config::AgentCapabilitiesConfig, String> {
    let toml_str = format!(
        r#"
[server]
bind = "127.0.0.1"

[agents.pi]
capabilities = {caps_toml}

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#
    );
    Config::load_from_str(&toml_str)
        .map(|c| c.agents["pi"].capabilities.clone())
        .map_err(|e| e.to_string())
}

#[test]
fn config_input_list_is_read() {
    let c = load_agent_caps(r#"{ input = ["text", "image", "audio"] }"#).unwrap();
    assert_eq!(
        c.effective_input(&[Modality::Text]),
        vec![Modality::Text, Modality::Image, Modality::Audio]
    );
}

#[test]
fn config_vision_true_still_works_as_image_shorthand() {
    let c = load_agent_caps("{ vision = true, context_tokens = 64000 }").unwrap();
    assert_eq!(
        c.effective_input(&[Modality::Text]),
        vec![Modality::Text, Modality::Image]
    );
    assert_eq!(c.context_tokens, 64_000);
    let c = load_agent_caps("{ vision = false }").unwrap();
    assert_eq!(c.effective_input(&Modality::ALL), vec![Modality::Text]);
}

#[test]
fn config_vision_and_input_together_is_an_error() {
    let err = load_agent_caps(r#"{ vision = true, input = ["text"] }"#).expect_err("both set");
    assert!(err.contains("vision") && err.contains("input"), "{err}");
}

#[test]
fn config_neither_set_uses_the_agents_own_default() {
    let c = load_agent_caps("{ context_tokens = 1000 }").unwrap();
    assert_eq!(c.effective_input(&[Modality::Text]), vec![Modality::Text]);
    assert_eq!(c.effective_input(&Modality::ALL), Modality::ALL.to_vec());
}

#[test]
fn pi_adapter_takes_text_only_unless_configured() {
    let dir = tempfile::tempdir().unwrap();
    let make = |cfg: gateway::config::AgentConfig| {
        gateway::adapters::pi::PiAdapter::new(
            cfg,
            dir.path(),
            Arc::new(gateway::keys::KeyResolver::new()),
            60,
        )
        .capabilities()
    };
    assert_eq!(
        make(gateway::config::AgentConfig::default()).input,
        vec![Modality::Text]
    );
    let mut cfg = gateway::config::AgentConfig::default();
    cfg.capabilities.input = Some(vec![Modality::Text, Modality::Image]);
    assert!(make(cfg).takes(Modality::Image));
}

// ---------------------------------------------------------------------------------------------
// Part 3: the server with two fake agents
// ---------------------------------------------------------------------------------------------

const TEST_TOKEN: &str = "test-token-0123456789abcdef0123456789";

struct TwoAgentServer {
    base_url: String,
    fake: FakeAdapter,
    pi: FakeAdapter,
    health: Arc<HealthCache>,
    _data_dir: PathBuf,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

/// A server whose profile allows `allowed` (in order) with `default_agent`. The fake kinds are
/// `fake` (takes `fake_input`) and `pi` (takes `pi_input`).
async fn spawn_two(
    allowed: &[&str],
    default_agent: Option<&str>,
    fake_input: Vec<Modality>,
    pi_input: Vec<Modality>,
    data_dir: PathBuf,
) -> TwoAgentServer {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TEST_TOKEN),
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
    let config = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            ..ServerConfig::default()
        },
        profiles,
        ..Config::default()
    };

    let fake = FakeAdapter::builder().input(fake_input).build();
    let pi = FakeAdapter::builder().kind(AgentKind::Pi).input(pi_input).build();
    let mut adapters: std::collections::HashMap<AgentKind, Arc<dyn Adapter>> =
        std::collections::HashMap::new();
    adapters.insert(AgentKind::Fake, Arc::new(fake.clone()));
    adapters.insert(AgentKind::Claude, Arc::new(fake.rekinded(AgentKind::Claude)));
    adapters.insert(AgentKind::Pi, Arc::new(pi.clone()));
    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(config.server.clone(), adapters);
    let conversations = gateway::conversations::ConversationsManager::with_data_dir(
        config.clone(),
        supervisor.clone(),
        data_dir.clone(),
    );
    let health = conversations.health_cache();
    let app =
        gateway::api::router_with_conversations(config, supervisor, conversations, Arc::new(fake.clone()));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    TwoAgentServer {
        base_url: format!("http://127.0.0.1:{port}"),
        fake,
        pi,
        health,
        _data_dir: data_dir,
        _shutdown: shutdown_tx,
    }
}

async fn post(server: &TwoAgentServer, conv: &str, model: &str, messages: Value) -> (u16, Value) {
    let res = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", server.base_url))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", conv)
        .json(&json!({"model": model, "messages": messages, "stream": false}))
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    let body: Value = res.json().await.unwrap_or(Value::Null);
    (status, body)
}

fn image_message(text: &str) -> Value {
    json!({"role": "user", "content": [
        {"type": "text", "text": text},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]})
}

fn error_code(body: &Value) -> String {
    body["error"]["code"].as_str().unwrap_or("").to_string()
}

fn error_message(body: &Value) -> String {
    body["error"]["message"].as_str().unwrap_or("").to_string()
}

#[tokio::test]
async fn http_image_to_a_text_only_override_is_refused_with_the_suggestion() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["claude", "pi"],
        None,
        Modality::ALL.to_vec(),
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let (status, body) = post(&s, "c1", "orion/pi", json!([image_message("what is this?")])).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(error_code(&body), "unsupported_content");
    let msg = error_message(&body);
    assert!(msg.contains("orion/pi can't take image input"), "{msg}");
    assert!(msg.contains("capabilities.input is [text]"), "{msg}");
    assert!(msg.contains("Use orion/claude"), "{msg}");
    assert_eq!(
        s.pi.start_count(),
        0,
        "no agent was started for a refused request"
    );
    assert_eq!(s.fake.start_count(), 0);
}

#[tokio::test]
async fn http_image_with_no_override_goes_to_the_agent_that_can_take_it() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        Some("pi"),
        Modality::ALL.to_vec(),
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let (status, body) = post(&s, "c2", "orion", json!([image_message("what is this?")])).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(s.fake.start_count(), 1, "the image went to the agent that sees");
    assert_eq!(s.pi.start_count(), 0, "the default (text-only) was skipped");
}

#[tokio::test]
async fn http_image_no_agent_can_take_is_400() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["claude", "pi"],
        None,
        vec![Modality::Text],
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let (status, body) = post(&s, "c3", "orion", json!([image_message("what is this?")])).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(error_code(&body), "unsupported_content");
    assert!(error_message(&body).contains("image"), "{}", error_message(&body));
}

#[tokio::test]
async fn http_audio_part_is_checked_like_an_image() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["claude", "pi"],
        None,
        vec![Modality::Text, Modality::Image],
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let msg = json!([{"role": "user", "content": [
        {"type": "text", "text": "transcribe"},
        {"type": "input_audio", "input_audio": {"data": "AAAA", "format": "wav"}}]}]);
    let (status, body) = post(&s, "c4", "orion", msg).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(error_code(&body), "unsupported_content");
    assert!(error_message(&body).contains("audio"), "{}", error_message(&body));
}

#[tokio::test]
async fn http_unknown_content_part_type_is_a_400_naming_the_type() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["fake"],
        None,
        Modality::ALL.to_vec(),
        Modality::ALL.to_vec(),
        temp.path().into(),
    )
    .await;
    let msg = json!([{"role": "user", "content": [{"type": "hologram", "hologram": {}}]}]);
    let (status, body) = post(&s, "c5", "orion", msg).await;
    assert_eq!(status, 400, "{body}");
    assert!(
        error_message(&body).contains("hologram"),
        "{}",
        error_message(&body)
    );
}

#[tokio::test]
async fn http_file_part_parses_and_routes_to_an_agent_that_takes_files() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        Some("pi"),
        Modality::ALL.to_vec(),
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let msg = json!([{"role": "user", "content": [
        {"type": "text", "text": "summarise"},
        {"type": "file", "file": {"file_data": "data:application/pdf;base64,JVBERi0xLjQK", "filename": "a.pdf"}}]}]);
    let (status, body) = post(&s, "c6", "orion", msg).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(s.fake.start_count(), 1);
}

#[tokio::test]
async fn http_pin_is_kept_across_turns() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        Some("pi"),
        Modality::ALL.to_vec(),
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "c7", "orion", json!([{"role": "user", "content": "one"}])).await;
    assert_eq!(st, 200);
    let (st, _) = post(
        &s,
        "c7",
        "orion",
        json!([{"role": "user", "content": "one"}, {"role": "assistant", "content": "echo: one"},
               {"role": "user", "content": "two"}]),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(s.pi.start_count(), 1, "one session on the pinned agent");
    assert_eq!(s.fake.start_count(), 0);
    let sessions = s.pi.recorded_sessions();
    let turns = s.pi.turns_for_session(&sessions[0]);
    assert_eq!(turns.len(), 2);
    assert!(turns[1].is_delta, "the second turn is a delta on the same agent");
}

#[tokio::test]
async fn http_pin_moves_for_an_image_and_the_new_agent_gets_the_history_rebuilt() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        Some("pi"),
        Modality::ALL.to_vec(),
        vec![Modality::Text],
        temp.path().into(),
    )
    .await;
    let (st, _) = post(
        &s,
        "c8",
        "orion",
        json!([{"role": "user", "content": "first question"}]),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(s.pi.start_count(), 1);

    let (st, body) = post(
        &s,
        "c8",
        "orion",
        json!([{"role": "user", "content": "first question"},
               {"role": "assistant", "content": "echo: first question"},
               image_message("and this picture?")]),
    )
    .await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        s.fake.start_count(),
        1,
        "the image moved the pin to the agent that sees"
    );
    let sessions = s.fake.recorded_sessions();
    let turns = s.fake.turns_for_session(&sessions[0]);
    assert_eq!(turns.len(), 1);
    assert!(!turns[0].is_delta, "a moved pin starts a fresh lease");
    assert!(
        turns[0].text.contains("first question"),
        "the history is rebuilt for the new agent: {}",
        turns[0].text
    );

    // The pin now sits on the new agent: a text-only follow-up stays there, as a delta.
    let (st, _) = post(
        &s,
        "c8",
        "orion",
        json!([{"role": "user", "content": "first question"},
               {"role": "assistant", "content": "echo: first question"},
               image_message("and this picture?"),
               {"role": "assistant", "content": "echo: x"},
               {"role": "user", "content": "thanks"}]),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(s.fake.start_count(), 1);
    assert_eq!(s.pi.start_count(), 1, "pi was not started again");
    let turns = s.fake.turns_for_session(&sessions[0]);
    assert_eq!(turns.len(), 2);
    assert!(turns[1].is_delta);
}

#[tokio::test]
async fn http_pin_moves_when_its_agent_turns_unhealthy() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        Some("pi"),
        Modality::ALL.to_vec(),
        Modality::ALL.to_vec(),
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "c9", "orion", json!([{"role": "user", "content": "one"}])).await;
    assert_eq!(st, 200);
    assert_eq!(s.pi.start_count(), 1);
    s.health.mark_unhealthy(&AgentKind::Pi);
    let (st, body) = post(
        &s,
        "c9",
        "orion",
        json!([{"role": "user", "content": "one"}, {"role": "assistant", "content": "echo: one"},
               {"role": "user", "content": "two"}]),
    )
    .await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.fake.start_count(), 1, "the unhealthy pin moved");
}

#[tokio::test]
async fn http_every_agent_unhealthy_is_503_no_agent_available() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        None,
        Modality::ALL.to_vec(),
        Modality::ALL.to_vec(),
        temp.path().into(),
    )
    .await;
    s.health.mark_unhealthy(&AgentKind::Pi);
    s.health.mark_unhealthy(&AgentKind::Claude);
    let (st, body) = post(&s, "c10", "orion", json!([{"role": "user", "content": "hi"}])).await;
    assert_eq!(st, 503, "{body}");
    assert_eq!(error_code(&body), "no_agent_available");
}

#[tokio::test]
async fn http_override_wins_over_health() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["pi", "claude"],
        Some("claude"),
        Modality::ALL.to_vec(),
        Modality::ALL.to_vec(),
        temp.path().into(),
    )
    .await;
    s.health.mark_unhealthy(&AgentKind::Pi);
    let (st, body) = post(&s, "c11", "orion/pi", json!([{"role": "user", "content": "hi"}])).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.pi.start_count(), 1);
}

#[tokio::test]
async fn http_a_profile_with_one_agent_behaves_as_before() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_two(
        &["fake"],
        None,
        Modality::ALL.to_vec(),
        Modality::ALL.to_vec(),
        temp.path().into(),
    )
    .await;
    // Even a cached "unhealthy" doesn't refuse a profile that has nowhere else to go.
    s.health.mark_unhealthy(&AgentKind::Fake);
    let (st, body) = post(&s, "c12", "orion", json!([{"role": "user", "content": "hello"}])).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["choices"][0]["message"]["content"], "echo: hello");
    let (st, _) = post(
        &s,
        "c12",
        "orion",
        json!([{"role": "user", "content": "hello"}, {"role": "assistant", "content": "echo: hello"},
               {"role": "user", "content": "again"}]),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(s.fake.start_count(), 1);
    let sessions = s.fake.recorded_sessions();
    assert!(s.fake.turns_for_session(&sessions[0])[1].is_delta);
    assert_eq!(s.pi.start_count(), 0);
}

// ---------------------------------------------------------------------------------------------
// Part 4: `gateway check` prints each agent's input list
// ---------------------------------------------------------------------------------------------

#[test]
fn check_prints_each_agents_input_list() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("gateway.toml");
    std::fs::write(
        &path,
        r#"
[server]
bind = "127.0.0.1"

[agents.pi]
capabilities = { input = ["text", "image"] }

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["fake", "pi"]
"#,
    )
    .unwrap();
    let assert = assert_cmd::Command::cargo_bin("gateway")
        .unwrap()
        .args(["check", "--config", path.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("agent 'pi': input [text, image]"), "{stdout}");
    assert!(
        stdout.contains("agent 'fake': input [text, image, audio, file]"),
        "{stdout}"
    );
}

#[test]
fn check_shows_text_only_for_pi_without_configuration() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("gateway.toml");
    std::fs::write(
        &path,
        r#"
[server]
bind = "127.0.0.1"

[agents.pi]

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["pi"]
"#,
    )
    .unwrap();
    let assert = assert_cmd::Command::cargo_bin("gateway")
        .unwrap()
        .args(["check", "--config", path.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("agent 'pi': input [text]"), "{stdout}");
}

#[tokio::test]
async fn http_a_kind_with_no_adapter_is_never_chosen_but_an_override_still_fails_as_before() {
    let temp = tempfile::tempdir().unwrap();
    // `agy` is allowed and is the default, but only `claude` and `pi` have adapters.
    let s = spawn_two(
        &["agy", "claude"],
        Some("agy"),
        Modality::ALL.to_vec(),
        Modality::ALL.to_vec(),
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "c13", "orion", json!([{"role": "user", "content": "hi"}])).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        s.fake.start_count(),
        1,
        "the default had no adapter, so the next agent answered"
    );
    let (st, _) = post(&s, "c14", "orion/agy", json!([{"role": "user", "content": "hi"}])).await;
    assert_ne!(
        st, 200,
        "an override to a kind with no adapter fails at the acquire, as before"
    );
}

// ---------------------------------------------------------------------------------------------
// Part 5: escalation and the fallback agent (decision 3)
// ---------------------------------------------------------------------------------------------

/// Like [`spawn_two`], with the two fakes given and the server settings adjustable.
async fn spawn_with(
    fake: FakeAdapter,
    pi: FakeAdapter,
    allowed: &[&str],
    default_agent: Option<&str>,
    stream_default: bool,
    tweak: impl FnOnce(&mut ServerConfig),
    data_dir: PathBuf,
) -> TwoAgentServer {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TEST_TOKEN),
            allowed_agents: allowed.iter().map(|s| s.to_string()).collect(),
            default_agent: default_agent.map(str::to_string),
            keepalive_seconds: 20,
            stream_default,
            default_workspace: DefaultWorkspace::Empty,
            tool_policy: PolicyLevel::All,
            conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
            ..ProfileConfig::default()
        },
    );
    let mut server = ServerConfig {
        bind: "127.0.0.1".to_string(),
        port,
        ..ServerConfig::default()
    };
    tweak(&mut server);
    let config = Config {
        server,
        profiles,
        ..Config::default()
    };
    let mut adapters: std::collections::HashMap<AgentKind, Arc<dyn Adapter>> =
        std::collections::HashMap::new();
    adapters.insert(AgentKind::Fake, Arc::new(fake.clone()));
    adapters.insert(AgentKind::Claude, Arc::new(fake.rekinded(AgentKind::Claude)));
    adapters.insert(AgentKind::Pi, Arc::new(pi.clone()));
    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(config.server.clone(), adapters);
    let conversations = gateway::conversations::ConversationsManager::with_data_dir(
        config.clone(),
        supervisor.clone(),
        data_dir.clone(),
    );
    let health = conversations.health_cache();
    let app =
        gateway::api::router_with_conversations(config, supervisor, conversations, Arc::new(fake.clone()));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    TwoAgentServer {
        base_url: format!("http://127.0.0.1:{port}"),
        fake,
        pi,
        health,
        _data_dir: data_dir,
        _shutdown: shutdown_tx,
    }
}

fn pi_fake() -> FakeAdapter {
    FakeAdapter::builder().kind(AgentKind::Pi).build()
}

/// A streaming request; returns the status and the whole SSE text.
async fn post_stream(server: &TwoAgentServer, conv: &str, model: &str, messages: Value) -> (u16, String) {
    let res = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", server.base_url))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", conv)
        .json(&json!({"model": model, "messages": messages, "stream": true}))
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    (status, res.text().await.unwrap_or_default())
}

fn one_user(text: &str) -> Value {
    json!([{"role": "user", "content": text}])
}

#[tokio::test]
async fn esc_a_start_failure_falls_back_to_the_next_agent() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().start_failure(true).build();
    let s = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "e1", "orion", one_user("hello")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["choices"][0]["message"]["content"], "echo: hello");
    assert_eq!(s.pi.start_count(), 1, "the fallback agent answered");
    assert!(
        !s.health.is_healthy(&AgentKind::Claude),
        "the failed kind is marked unhealthy"
    );
}

#[tokio::test]
async fn esc_an_agent_error_before_content_falls_back_and_the_pin_moves() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("first agent broke").build();
    let s = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "e2", "orion", one_user("hello")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["choices"][0]["message"]["content"], "echo: hello");
    assert!(!s.health.is_healthy(&AgentKind::Claude));
    // The pin moved: the next turn extends the conversation on the fallback agent, as a delta.
    s.fake.set_send_failure(None);
    let (st, _) = post(
        &s,
        "e2",
        "orion",
        json!([{"role": "user", "content": "hello"}, {"role": "assistant", "content": "echo: hello"},
               {"role": "user", "content": "again"}]),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(s.pi.start_count(), 1);
    let sessions = s.pi.recorded_sessions();
    let turns = s.pi.turns_for_session(&sessions[0]);
    assert_eq!(turns.len(), 2);
    assert!(turns[1].is_delta, "the pin is on pi now");
}

#[tokio::test]
async fn esc_the_retry_gets_a_fresh_lease_with_the_history_rebuilt() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "e3", "orion", one_user("first question")).await;
    assert_eq!(st, 200);
    s.fake.set_send_failure(Some("boom".to_string()));
    let (st, body) = post(
        &s,
        "e3",
        "orion",
        json!([{"role": "user", "content": "first question"},
               {"role": "assistant", "content": "echo: first question"},
               {"role": "user", "content": "second question"}]),
    )
    .await;
    assert_eq!(st, 200, "{body}");
    let sessions = s.pi.recorded_sessions();
    assert_eq!(sessions.len(), 1);
    let turns = s.pi.turns_for_session(&sessions[0]);
    assert_eq!(turns.len(), 1);
    assert!(!turns[0].is_delta, "a fresh lease is a full turn");
    assert!(
        turns[0].text.contains("first question") && turns[0].text.contains("second question"),
        "the history is rebuilt for the new agent: {}",
        turns[0].text
    );
}

#[tokio::test]
async fn esc_a_streaming_turn_falls_back_before_the_first_content_chunk() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("first agent broke").build();
    let s = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        true,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, text) = post_stream(&s, "e4", "orion", one_user("hello")).await;
    assert_eq!(st, 200);
    assert!(text.contains("\"content\":\"echo: \""), "{text}");
    assert!(text.contains("\"content\":\"hello\""), "{text}");
    assert!(
        !text.contains("first agent broke") && !text.contains("agent_error"),
        "{text}"
    );
    assert!(text.contains("[DONE]"));
}

#[tokio::test]
async fn esc_after_the_first_content_chunk_a_streaming_turn_does_not_escalate() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        true,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, text) = post_stream(&s, "e5", "orion", one_user("#text-then-error")).await;
    assert_eq!(st, 200);
    assert!(text.contains("partial answer"), "{text}");
    assert!(
        text.contains("agent_error"),
        "an error chunk follows the content: {text}"
    );
    assert!(text.contains("[DONE]"));
    assert_eq!(
        s.pi.start_count(),
        0,
        "no second agent after content reached the client"
    );
}

#[tokio::test]
async fn esc_a_non_streaming_turn_may_escalate_after_content_because_nothing_was_written() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    // The fallback fake fails the same prompt, so the client gets the second error; what matters
    // is that the second agent was tried although the first had produced text.
    let (st, body) = post(&s, "e6", "orion", one_user("#text-then-error")).await;
    assert_eq!(st, 500, "{body}");
    assert_eq!(s.pi.start_count(), 1, "the second agent was tried");
}

#[tokio::test]
async fn esc_an_override_never_escalates() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().start_failure(true).build();
    let s = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "e7", "orion/claude", one_user("hello")).await;
    assert_ne!(st, 200, "{body}");
    assert_eq!(s.pi.start_count(), 0, "the client named the agent");

    let temp2 = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("named agent broke").build();
    let s2 = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp2.path().into(),
    )
    .await;
    let (st, body) = post(&s2, "e7b", "orion/claude", one_user("hello")).await;
    assert_eq!(st, 500, "{body}");
    assert!(error_message(&body).contains("named agent broke"), "{body}");
    assert_eq!(s2.pi.start_count(), 0);
}

#[tokio::test]
async fn esc_a_second_failure_ends_the_turn_with_the_second_error() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("first-boom").build();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .send_failure("second-boom")
        .build();
    let s = spawn_with(
        fake,
        pi,
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "e8", "orion", one_user("hello")).await;
    assert_eq!(st, 500, "{body}");
    let msg = error_message(&body);
    assert!(msg.contains("second-boom"), "{msg}");
    assert!(!msg.contains("first-boom"), "{msg}");
    assert_eq!(s.fake.start_count(), 1, "one try per agent, not a loop");
    assert_eq!(s.pi.start_count(), 1);

    // The same in a stream: the error chunk carries the second error.
    let temp2 = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("first-boom").build();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .send_failure("second-boom")
        .build();
    let s2 = spawn_with(
        fake,
        pi,
        &["claude", "pi"],
        Some("claude"),
        true,
        |_| {},
        temp2.path().into(),
    )
    .await;
    let (_, text) = post_stream(&s2, "e8s", "orion", one_user("hello")).await;
    assert!(
        text.contains("second-boom") && !text.contains("first-boom"),
        "{text}"
    );
    assert!(text.contains("[DONE]"));
}

#[tokio::test]
async fn esc_a_full_cap_does_not_spill_to_another_agent() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |c| {
            c.max_resident_agents = 1;
            c.slot_wait_seconds = 1;
        },
        temp.path().into(),
    )
    .await;
    // Conversation A holds the only slot for a while.
    let url = format!("{}/v1/chat/completions", s.base_url);
    let hold = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .header("Authorization", format!("Bearer {TEST_TOKEN}"))
            .header("X-Conversation-Id", "cap-a")
            .json(&json!({"model": "orion", "messages": [{"role": "user", "content": "#slow 3000"}], "stream": false}))
            .send()
            .await
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (st, body) = post(&s, "cap-b", "orion", one_user("hello")).await;
    assert_eq!(st, 503, "{body}");
    assert_eq!(error_code(&body), "no_agent_slot");
    assert_eq!(s.pi.start_count(), 0, "the router never spills on a full cap");
    assert!(
        s.health.is_healthy(&AgentKind::Claude),
        "a full cap is not a failure"
    );
    let _ = hold.await;
}

// ---------------------------------------------------------------------------------------------
// Part 6: every failed kind is marked unhealthy (decision 1), only for failures of the agent
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn health_the_second_agent_is_marked_unhealthy_when_it_fails_too() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("first-boom").build();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .send_failure("second-boom")
        .build();
    let s = spawn_with(
        fake,
        pi,
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "h1", "orion", one_user("hello")).await;
    assert_eq!(st, 500);
    assert!(!s.health.is_healthy(&AgentKind::Claude), "the first kind");
    assert!(
        !s.health.is_healthy(&AgentKind::Pi),
        "the second kind failed too but reads healthy"
    );
}

#[tokio::test]
async fn health_the_second_agents_start_failure_is_marked_too() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().start_failure(true).build();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .start_failure(true)
        .build();
    let s = spawn_with(
        fake,
        pi,
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "h2", "orion", one_user("hello")).await;
    assert_ne!(st, 200);
    assert!(!s.health.is_healthy(&AgentKind::Claude));
    assert!(!s.health.is_healthy(&AgentKind::Pi));
}

#[tokio::test]
async fn health_an_override_turn_that_fails_marks_its_kind_without_escalating() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("named agent broke").build();
    let s = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("pi"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "h3", "orion/claude", one_user("hello")).await;
    assert_eq!(st, 500);
    assert_eq!(s.pi.start_count(), 0, "still no escalation");
    assert!(
        !s.health.is_healthy(&AgentKind::Claude),
        "an agent error marks the kind"
    );
    assert!(s.health.is_healthy(&AgentKind::Pi));

    let temp2 = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().start_failure(true).build();
    let s2 = spawn_with(
        fake,
        pi_fake(),
        &["claude", "pi"],
        Some("pi"),
        false,
        |_| {},
        temp2.path().into(),
    )
    .await;
    let (st, _) = post(&s2, "h3b", "orion/claude", one_user("hello")).await;
    assert_ne!(st, 200);
    assert!(
        !s2.health.is_healthy(&AgentKind::Claude),
        "a start failure marks the kind"
    );
}

#[tokio::test]
async fn health_an_agent_error_after_content_marks_the_kind() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        true,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (_, text) = post_stream(&s, "h4", "orion", one_user("#text-then-error")).await;
    assert!(
        text.contains("partial answer") && text.contains("agent_error"),
        "{text}"
    );
    assert!(!s.health.is_healthy(&AgentKind::Claude));
    assert_eq!(s.pi.start_count(), 0, "after content it still does not escalate");
}

#[tokio::test]
async fn health_a_one_agent_profile_is_never_marked() {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeAdapter::builder().send_failure("boom").build();
    let s = spawn_with(
        fake,
        pi_fake(),
        &["fake"],
        None,
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, _) = post(&s, "h5", "orion", one_user("hello")).await;
    assert_eq!(st, 500);
    assert!(
        s.health.is_healthy(&AgentKind::Fake),
        "nowhere else to route, so nothing to avoid"
    );
}

#[tokio::test]
async fn health_client_errors_do_not_mark_a_kind() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["claude", "pi"],
        Some("claude"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    // A remote image URL is a 400 of the client's own.
    let (st, _) = post(
        &s,
        "h6",
        "orion",
        json!([{"role": "user", "content": [
            {"type": "text", "text": "look"},
            {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}]}]),
    )
    .await;
    assert_eq!(st, 400);
    // An unknown content part type is the client's too.
    let (st, _) = post(
        &s,
        "h6b",
        "orion",
        json!([{"role": "user", "content": [{"type": "hologram", "hologram": {}}]}]),
    )
    .await;
    assert_eq!(st, 400);
    assert!(s.health.is_healthy(&AgentKind::Claude));
    assert!(s.health.is_healthy(&AgentKind::Pi));
}

// ---------------------------------------------------------------------------------------------
// Part 6: the fake agent is never routed unless it is named or is the only allowed agent
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn nofake_a_failed_pi_start_does_not_escalate_to_fake() {
    let temp = tempfile::tempdir().unwrap();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .start_failure(true)
        .build();
    let s = spawn_with(
        FakeAdapter::default(),
        pi,
        &["pi", "fake"],
        Some("pi"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "n1", "orion", one_user("hello")).await;
    assert_ne!(st, 200, "the client gets Pi's error, not echo text: {body}");
    assert_eq!(s.fake.start_count(), 0, "fake was never started");
    assert!(body["error"].is_object(), "{body}");
}

#[tokio::test]
async fn nofake_an_unavailable_pi_does_not_make_fake_the_first_available() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["pi", "fake"],
        None,
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    s.health.mark_unhealthy(&AgentKind::Pi);
    let (st, body) = post(&s, "n2", "orion", one_user("hello")).await;
    assert_ne!(st, 200, "{body}");
    assert_eq!(s.fake.start_count(), 0);
}

#[tokio::test]
async fn nofake_a_pin_on_fake_from_an_override_is_dropped_for_an_unnamed_request() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["pi", "fake"],
        Some("pi"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    // Naming fake still works.
    let (st, body) = post(&s, "n3", "orion/fake", one_user("one")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.fake.start_count(), 1);
    // The next request names nothing: the pin on fake is not kept, Pi answers.
    let msgs = json!([
        {"role": "user", "content": "one"},
        {"role": "assistant", "content": "echo: one"},
        {"role": "user", "content": "two"}
    ]);
    let (st, body) = post(&s, "n3", "orion", msgs).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.pi.start_count(), 1, "re-routed to Pi");
    assert_eq!(s.fake.start_count(), 1, "fake got no second turn");
}

#[tokio::test]
async fn nofake_a_profile_with_only_fake_still_routes_to_fake() {
    let temp = tempfile::tempdir().unwrap();
    let s = spawn_with(
        FakeAdapter::default(),
        pi_fake(),
        &["fake"],
        None,
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, body) = post(&s, "n4", "orion", one_user("hello")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["choices"][0]["message"]["content"], "echo: hello");
    assert_eq!(s.fake.start_count(), 1);
}

#[test]
fn nofake_route_excludes_fake_unless_named_or_alone() {
    let mut input = base_input();
    input.allowed = vec![AgentKind::Fake, AgentKind::Pi];
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Pi, "{}", choice.reason);
    input
        .agents
        .iter_mut()
        .find(|v| v.kind == AgentKind::Pi)
        .unwrap()
        .healthy = false;
    assert!(route(&input, &DefaultDecider).is_err(), "no fallback to fake");
    input.override_kind = Some(AgentKind::Fake);
    assert_eq!(route(&input, &DefaultDecider).unwrap().kind, AgentKind::Fake);
    input.override_kind = None;
    input.allowed = vec![AgentKind::Fake];
    assert_eq!(route(&input, &DefaultDecider).unwrap().kind, AgentKind::Fake);
}

// ---------------------------------------------------------------------------------------------
// #025 S1: per-agent cooldowns
// ---------------------------------------------------------------------------------------------

use gateway::router::{CooldownConfig, CooldownInfo, SkippedCooling, cooldown_policy};
use std::sync::Mutex;
use std::time::Instant;

fn fake_clock(start: Instant) -> (Arc<Mutex<Instant>>, gateway::router::Clock) {
    let now = Arc::new(Mutex::new(start));
    let reader = now.clone();
    let clock: gateway::router::Clock = Arc::new(move || *reader.lock().unwrap());
    (now, clock)
}

fn cooling(code: &str, secs: u64, count: u32, trial_in_flight: bool) -> CooldownInfo {
    CooldownInfo {
        code: code.to_string(),
        remaining: Duration::from_secs(secs),
        count,
        trial_in_flight,
    }
}

#[test]
fn cooldown_table_first_length_doubling_and_max() {
    let cases = [
        ("quota", 900, 7200),
        ("auth", 300, 3600),
        ("rate_limit", 60, 1800),
        ("provider_error", 60, 600),
        ("network", 60, 600),
        ("process_exited", 60, 600),
        ("start_failed", 60, 600),
        ("start_timeout", 60, 600),
        ("other", 60, 300),
    ];
    for (code, first, max) in cases {
        let (_, f, m) = cooldown_policy(code).unwrap_or_else(|| panic!("{code} should cool"));
        assert_eq!((f.as_secs(), m.as_secs()), (first, max), "{code}");

        let (now, clock) = fake_clock(Instant::now());
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);
        let mut expected = first;
        for step in 1..=10 {
            assert!(cache.record_failure(&AgentKind::Pi, code), "{code} step {step}");
            let info = cache.cooldown_info(&AgentKind::Pi).expect("cooling");
            assert_eq!(info.code, code);
            assert_eq!(info.count, step);
            assert_eq!(info.remaining.as_secs(), expected, "{code} step {step}");
            assert!(!info.trial_in_flight);
            assert!(!cache.is_healthy(&AgentKind::Pi));
            *now.lock().unwrap() += Duration::from_secs(expected + 1);
            expected = (expected * 2).min(max);
        }
    }
}

#[test]
fn cooldown_ignores_context_length_malformed_tool_call_and_unknown_codes() {
    let (_, clock) = fake_clock(Instant::now());
    let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);
    for code in [
        "context_length",
        "tool_call_malformed",
        "cancelled",
        "superseded",
        "deadline_exceeded",
    ] {
        assert!(!cache.record_failure(&AgentKind::Pi, code), "{code}");
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none(), "{code}");
        assert!(cache.is_healthy(&AgentKind::Pi), "{code}");
    }
}

#[test]
fn cooldown_max_seconds_caps_every_code_and_disabled_falls_back_to_ttl() {
    let (now, clock) = fake_clock(Instant::now());
    let cache = HealthCache::with_config(
        Duration::from_secs(30),
        CooldownConfig {
            enabled: true,
            max_duration: Duration::from_secs(20),
        },
        clock,
    );
    assert!(cache.record_failure(&AgentKind::Pi, "quota"));
    assert_eq!(
        cache.cooldown_info(&AgentKind::Pi).unwrap().remaining.as_secs(),
        20
    );
    *now.lock().unwrap() += Duration::from_secs(20);
    assert!(cache.is_trial_due(&AgentKind::Pi));

    let (now2, clock2) = fake_clock(Instant::now());
    let disabled = HealthCache::with_config(
        Duration::from_secs(30),
        CooldownConfig {
            enabled: false,
            max_duration: Duration::from_secs(7200),
        },
        clock2,
    );
    assert!(disabled.record_failure(&AgentKind::Pi, "quota"));
    assert!(disabled.cooldown_info(&AgentKind::Pi).is_none());
    assert!(!disabled.is_healthy(&AgentKind::Pi));
    *now2.lock().unwrap() += Duration::from_secs(31);
    assert!(disabled.is_healthy(&AgentKind::Pi));
}

#[test]
fn cooldown_config_defaults_and_validation() {
    let toml = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = Config::load_from_str(toml).unwrap();
    assert!(cfg.gateway.agent_cooldown);
    assert_eq!(cfg.gateway.agent_cooldown_max_seconds, 7200);

    let bad = r#"
[gateway]
agent_cooldown_max_seconds = 0

[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    assert!(Config::load_from_str(bad).is_err());
}

#[test]
fn cooldown_trial_is_single_flight_and_drop_releases_slot() {
    let (now, clock) = fake_clock(Instant::now());
    let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);
    assert!(cache.record_failure(&AgentKind::Pi, "network"));
    assert!(!cache.is_trial_due(&AgentKind::Pi));
    assert!(cache.try_claim_trial(&AgentKind::Pi).is_none());

    // Advance past the 60 s cooldown.
    *now.lock().unwrap() += Duration::from_secs(60);
    assert!(cache.is_trial_due(&AgentKind::Pi));
    assert!(cache.cooldown_info(&AgentKind::Pi).is_none());

    let guard = cache.try_claim_trial(&AgentKind::Pi).expect("first trial");
    assert!(!cache.is_trial_due(&AgentKind::Pi));
    assert!(cache.try_claim_trial(&AgentKind::Pi).is_none(), "only one trial");
    let info = cache.cooldown_info(&AgentKind::Pi).expect("in flight");
    assert!(info.trial_in_flight);
    assert!(!cache.is_healthy(&AgentKind::Pi));

    // Cancelled / superseded / dropped trial releases the slot.
    drop(guard);
    assert!(cache.is_trial_due(&AgentKind::Pi));
    assert!(cache.cooldown_info(&AgentKind::Pi).is_none());

    // A failure during a trial doubles the cooldown and invalidates the old guard's generation.
    let stale_guard = cache.try_claim_trial(&AgentKind::Pi).expect("second trial");
    assert!(cache.record_failure(&AgentKind::Pi, "network"));
    assert_eq!(
        cache.cooldown_info(&AgentKind::Pi).unwrap().remaining.as_secs(),
        120
    );
    assert!(!cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);
    *now.lock().unwrap() += Duration::from_secs(120);
    let new_guard = cache.try_claim_trial(&AgentKind::Pi).expect("third trial");
    drop(stale_guard);
    assert!(
        cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight,
        "stale guard must not clear newer trial"
    );

    // Success clears cooldown and count.
    new_guard.finish_success();
    assert!(cache.cooldown_info(&AgentKind::Pi).is_none());
    assert!(!cache.is_trial_due(&AgentKind::Pi));
    assert!(cache.record_failure(&AgentKind::Pi, "network"));
    assert_eq!(cache.cooldown_info(&AgentKind::Pi).unwrap().count, 1);
}

#[tokio::test]
async fn cooldown_refresh_if_stale_does_not_overwrite_cooldown() {
    let (now, clock) = fake_clock(Instant::now());
    let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);
    assert!(cache.record_failure(&AgentKind::Pi, "quota"));
    *now.lock().unwrap() += Duration::from_secs(60);
    let adapter = FakeAdapter::builder().kind(AgentKind::Pi).build();
    cache.refresh_if_stale(&AgentKind::Pi, &adapter).await;
    assert!(!cache.is_healthy(&AgentKind::Pi));
    assert_eq!(cache.cooldown_info(&AgentKind::Pi).unwrap().code, "quota");
    assert_eq!(
        cache.cooldown_info(&AgentKind::Pi).unwrap().remaining.as_secs(),
        840
    );
}

#[test]
fn route_skipped_cooling_is_separate_from_unhealthy() {
    let mut input = base_input();
    input.default_agent = Some(AgentKind::Pi);
    input.agents[0].healthy = false;
    input.agents[0].cooldown = Some(cooling("quota", 840, 1, false));
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(
        choice.skipped_unhealthy.is_empty(),
        "must not be listed as unhealthy"
    );
    assert_eq!(
        choice.skipped_cooling,
        vec![SkippedCooling {
            kind: AgentKind::Pi,
            code: "quota".to_string(),
        }]
    );
}

#[test]
fn route_pin_moves_when_cooling_and_records_skipped_cooling() {
    let mut input = base_input();
    input.pin = Some(AgentKind::Pi);
    input.agents[0].healthy = false;
    input.agents[0].cooldown = Some(cooling("auth", 300, 1, false));
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(choice.moved_pin);
    assert!(choice.reason.contains("cooling (auth"), "{}", choice.reason);
    assert!(choice.skipped_unhealthy.is_empty());
    assert_eq!(choice.skipped_cooling[0].kind, AgentKind::Pi);
    assert_eq!(choice.skipped_cooling[0].code, "auth");
}

#[test]
fn route_all_cooling_picks_soonest_and_never_refuses() {
    let mut input = base_input();
    input.allowed = vec![AgentKind::Pi, AgentKind::Agy];
    input.agents[0].healthy = false;
    input.agents[0].cooldown = Some(cooling("quota", 600, 1, false));
    input.agents[1].healthy = false;
    input.agents[1].cooldown = Some(cooling("network", 30, 1, false));
    let choice = route(&input, &DefaultDecider).expect("cooldown never refuses");
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(choice.reason.contains("ends first"), "{}", choice.reason);
    assert_eq!(
        choice.skipped_cooling,
        vec![SkippedCooling {
            kind: AgentKind::Pi,
            code: "quota".to_string(),
        }]
    );
    assert!(choice.skipped_unhealthy.is_empty());
}

#[test]
fn route_override_ignores_cooldown() {
    let mut input = base_input();
    input.override_kind = Some(AgentKind::Pi);
    input.agents[0].healthy = false;
    input.agents[0].cooldown = Some(cooling("quota", 900, 1, true));
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Pi);
    assert!(choice.skipped_cooling.is_empty());
    assert!(choice.skipped_unhealthy.is_empty());
}

#[tokio::test]
async fn server_quota_failure_cools_agent_and_skips_on_next_conversation() {
    let temp = tempfile::tempdir().unwrap();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .send_failure("HTTP 402 insufficient credits")
        .build();
    let s = spawn_with(
        FakeAdapter::default(),
        pi,
        &["pi", "claude"],
        Some("pi"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;

    // First conversation: pi fails with quota, escalates to claude.
    let (st, body) = post(&s, "cd-1", "orion", one_user("one")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.pi.start_count(), 1);
    let cd = s.health.cooldown_info(&AgentKind::Pi).expect("pi cooling");
    assert_eq!(cd.code, "quota");
    assert_eq!(cd.count, 1);

    // Second new conversation: skips pi straight to claude.
    let (st, body) = post(&s, "cd-2", "orion", one_user("two")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.pi.start_count(), 1, "pi was skipped");

    // Existing pin on claude stays even after pi recovers.
    s.health.record_success(&AgentKind::Pi);
    let msgs = json!([
        {"role": "user", "content": "two"},
        {"role": "assistant", "content": "echo: two"},
        {"role": "user", "content": "three"}
    ]);
    let (st, body) = post(&s, "cd-2", "orion", msgs).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(s.pi.start_count(), 1, "existing pin stays on claude");
}

#[tokio::test]
async fn server_sole_agent_never_cools() {
    let temp = tempfile::tempdir().unwrap();
    let pi = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .send_failure("HTTP 402 insufficient credits")
        .build();
    let s = spawn_with(
        FakeAdapter::default(),
        pi,
        &["pi"],
        Some("pi"),
        false,
        |_| {},
        temp.path().into(),
    )
    .await;
    let (st, _body) = post(&s, "sole-1", "orion", one_user("one")).await;
    assert_eq!(st, 500);
    assert!(s.health.cooldown_info(&AgentKind::Pi).is_none());
}

// ---------------------------------------------------------------------------------------------
// #025 S2: persistence and route reason wording
// ---------------------------------------------------------------------------------------------

use std::time::{SystemTime, UNIX_EPOCH};

fn fake_wall_clock(start: SystemTime) -> (Arc<Mutex<SystemTime>>, gateway::router::WallClock) {
    let now = Arc::new(Mutex::new(start));
    let reader = now.clone();
    let clock: gateway::router::WallClock = Arc::new(move || *reader.lock().unwrap());
    (now, clock)
}

#[test]
fn cooldown_persistence_round_trips_drops_expired_and_stores_minimal_fields() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(gateway::router::COOLDOWNS_FILENAME);
    let t0 = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let (mono, mono_clock) = fake_clock(Instant::now());
    let (wall, wall_clock) = fake_wall_clock(t0);

    let cache = HealthCache::with_persistence(
        Duration::from_secs(30),
        CooldownConfig::default(),
        mono_clock.clone(),
        wall_clock.clone(),
        path.clone(),
    );
    assert!(cache.record_failure(&AgentKind::Pi, "quota"));
    assert!(cache.record_failure(&AgentKind::Agy, "network"));

    // Verify JSON schema holds only agent name, code, count, ends_at.
    let raw: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let obj = raw.as_object().unwrap();
    assert_eq!(obj.len(), 2);
    let pi_obj = obj["pi"].as_object().unwrap();
    assert_eq!(pi_obj.len(), 3);
    assert_eq!(pi_obj["code"], "quota");
    assert_eq!(pi_obj["count"], 1);
    assert_eq!(pi_obj["ends_at"], 1_800_000_000 + 900);

    // Advance 120 s: agy (60 s) has expired, pi (900 s) is still cooling.
    *mono.lock().unwrap() += Duration::from_secs(120);
    *wall.lock().unwrap() += Duration::from_secs(120);

    let reloaded = HealthCache::with_persistence(
        Duration::from_secs(30),
        CooldownConfig::default(),
        mono_clock,
        wall_clock,
        path.clone(),
    );
    assert!(
        reloaded.cooldown_info(&AgentKind::Agy).is_none(),
        "expired dropped"
    );
    let pi_cd = reloaded.cooldown_info(&AgentKind::Pi).expect("pi still cooling");
    assert_eq!(pi_cd.code, "quota");
    assert_eq!(pi_cd.count, 1);
    assert_eq!(pi_cd.remaining.as_secs(), 780);

    // Clearing removes it from the file.
    reloaded.record_success(&AgentKind::Pi);
    let after: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(after.as_object().unwrap().len(), 0);
}

#[test]
fn cooldown_persistence_ignores_missing_and_corrupt_files() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.json");
    let t0 = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let (_, mono_clock) = fake_clock(Instant::now());
    let (_, wall_clock) = fake_wall_clock(t0);

    let c1 = HealthCache::with_persistence(
        Duration::from_secs(30),
        CooldownConfig::default(),
        mono_clock.clone(),
        wall_clock.clone(),
        missing,
    );
    assert!(c1.cooldown_info(&AgentKind::Pi).is_none());

    let corrupt = dir.path().join("corrupt.json");
    std::fs::write(&corrupt, b"{not valid json").unwrap();
    let c2 = HealthCache::with_persistence(
        Duration::from_secs(30),
        CooldownConfig::default(),
        mono_clock,
        wall_clock,
        corrupt,
    );
    assert!(c2.cooldown_info(&AgentKind::Pi).is_none());
}

#[test]
fn route_reason_includes_skipped_cooling_summary() {
    let mut input = base_input();
    input.default_agent = Some(AgentKind::Pi);
    input.agents[0].healthy = false;
    input.agents[0].cooldown = Some(cooling("quota", 840, 1, false));
    let choice = route(&input, &DefaultDecider).unwrap();
    assert_eq!(choice.kind, AgentKind::Agy);
    assert!(
        choice.reason.contains("skipped pi: cooling (quota, 14m left)"),
        "unexpected reason: {}",
        choice.reason
    );
}

#[test]
fn cooldown_persistence_serialized_writes_keep_newest_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(gateway::router::COOLDOWNS_FILENAME);
    let t0 = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let (_, mono_clock) = fake_clock(Instant::now());
    let (_, wall_clock) = fake_wall_clock(t0);

    let cache = Arc::new(HealthCache::with_persistence(
        Duration::from_secs(30),
        CooldownConfig::default(),
        mono_clock.clone(),
        wall_clock.clone(),
        path.clone(),
    ));

    let mut handles = Vec::new();
    for i in 0..8 {
        let c = cache.clone();
        handles.push(std::thread::spawn(move || {
            for j in 0..25 {
                let agent = if (i + j) % 2 == 0 {
                    AgentKind::Pi
                } else {
                    AgentKind::Agy
                };
                c.record_failure(&agent, "quota");
                if j % 3 == 0 {
                    c.record_success(&agent);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Final clears must never be overwritten by an earlier failure snapshot.
    cache.record_success(&AgentKind::Pi);
    cache.record_success(&AgentKind::Agy);

    let reloaded = HealthCache::with_persistence(
        Duration::from_secs(30),
        CooldownConfig::default(),
        mono_clock,
        wall_clock,
        path.clone(),
    );
    assert!(reloaded.cooldown_info(&AgentKind::Pi).is_none());
    assert!(reloaded.cooldown_info(&AgentKind::Agy).is_none());

    let after: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(after.as_object().unwrap().len(), 0);
}

// ---------------------------------------------------------------------------------------------
// #025 review fix round regression tests (B1-B5, SF1-SF2, N2-N4)
// ---------------------------------------------------------------------------------------------

mod fix_025_regressions {
    use super::*;
    use async_trait::async_trait;
    use gateway::adapters::{AgentEvent, AgentTurn, Health, SessionHandle, SessionSpec, TurnOutcome};
    use gateway::conversations::{ConversationsManager, TurnRequest};
    use gateway::keying::ConversationKey;
    use gateway::router::{COOLDOWNS_FILENAME, EnterOutcome, format_remaining, read_active_cooldowns};
    use gateway::supervisor::Supervisor;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::{Barrier, Notify, mpsc, oneshot};

    type SendHandler = Arc<
        dyn Fn(
                AgentTurn,
                mpsc::Sender<AgentEvent>,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>>,
                        > + Send,
                >,
            > + Send
            + Sync,
    >;

    struct ScriptedAdapter {
        kind: AgentKind,
        next_id: AtomicUsize,
        in_flight: AtomicUsize,
        max_concurrent: AtomicUsize,
        send_calls: AtomicUsize,
        handler: Mutex<SendHandler>,
    }

    impl ScriptedAdapter {
        fn new(kind: AgentKind) -> Arc<Self> {
            let default_handler: SendHandler = Arc::new(|_, tx| {
                Box::pin(async move {
                    let _ = tx.send(AgentEvent::TextDelta("ok".to_string())).await;
                    Ok(TurnOutcome::default())
                })
            });
            Arc::new(Self {
                kind,
                next_id: AtomicUsize::new(1),
                in_flight: AtomicUsize::new(0),
                max_concurrent: AtomicUsize::new(0),
                send_calls: AtomicUsize::new(0),
                handler: Mutex::new(default_handler),
            })
        }

        fn set_handler(&self, h: SendHandler) {
            *self.handler.lock().unwrap() = h;
        }
    }

    #[async_trait]
    impl Adapter for ScriptedAdapter {
        fn kind(&self) -> AgentKind {
            self.kind.clone()
        }

        async fn start(
            &self,
            _spec: &SessionSpec,
        ) -> Result<SessionHandle, Box<dyn std::error::Error + Send + Sync>> {
            let id = self.next_id.fetch_add(1, Ordering::SeqCst);
            Ok(SessionHandle {
                id: format!("fix-{}-{id}", self.kind),
            })
        }

        async fn send(
            &self,
            _s: &SessionHandle,
            turn: AgentTurn,
            out: mpsc::Sender<AgentEvent>,
        ) -> Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>> {
            self.send_calls.fetch_add(1, Ordering::SeqCst);
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_concurrent.fetch_max(cur, Ordering::SeqCst);
            let h = self.handler.lock().unwrap().clone();
            let res = h(turn, out).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            res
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
            Ok(true)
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

    fn make_cfg(allowed: &[&str], default: Option<&str>, max_secs: u64) -> Config {
        let allowed_toml: Vec<String> = allowed.iter().map(|a| format!("\"{a}\"")).collect();
        let default_line = default
            .map(|d| format!("default_agent = \"{d}\""))
            .unwrap_or_default();
        let mut agents = String::new();
        for a in allowed {
            agents.push_str(&format!("[agents.{a}]\n"));
        }
        let toml = format!(
            r#"
[gateway]
agent_cooldown = true
agent_cooldown_max_seconds = {max_secs}

[server]
bind = "127.0.0.1"
port = 0
max_concurrent_agents = 32

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = [{allowed}]
{default_line}
deadline_seconds = 30

{agents}
"#,
            allowed = allowed_toml.join(", ")
        );
        let cfg = Config::load_from_str(&toml).expect("valid config");
        cfg.validate().expect("validated");
        cfg
    }

    fn make_req(cfg: &Config, id: &str, text: &str, override_kind: Option<AgentKind>) -> TurnRequest {
        let profile = Arc::new(cfg.profiles["test"].clone());
        let messages = vec![json!({"role": "user", "content": text})];
        let raw_request = json!({"model": "orion", "stream": false, "messages": messages});
        TurnRequest {
            key: ConversationKey {
                profile: "test".to_string(),
                key: format!("fix:{id}"),
            },
            profile_name: "test".to_string(),
            profile,
            policy: PolicyLevel::None,
            model: "orion".to_string(),
            agent_override: override_kind,
            raw_request,
            messages,
            stream: false,
            include_usage: false,
        }
    }

    fn make_mgr(
        cfg: Config,
        adapters: HashMap<AgentKind, Arc<dyn Adapter>>,
        dir: &std::path::Path,
    ) -> ConversationsManager {
        let supervisor = Supervisor::new_with_adapters(cfg.server.clone(), adapters);
        ConversationsManager::new(cfg, supervisor, dir.to_path_buf())
    }

    #[test]
    fn b1_try_enter_agent_is_atomic_and_best_cooling_avoids_in_flight_trial() {
        let (now, clock) = fake_clock(Instant::now());
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);
        assert!(matches!(
            cache.try_enter_agent(&AgentKind::Pi),
            EnterOutcome::Ready
        ));

        cache.record_failure(&AgentKind::Pi, "network");
        assert!(matches!(
            cache.try_enter_agent(&AgentKind::Pi),
            EnterOutcome::Cooling(cd) if !cd.trial_in_flight && cd.remaining == Duration::from_secs(60)
        ));

        *now.lock().unwrap() += Duration::from_secs(60);
        let guard = match cache.try_enter_agent(&AgentKind::Pi) {
            EnterOutcome::ClaimedTrial(g) => g,
            _ => panic!("expected trial claim"),
        };
        assert!(matches!(
            cache.try_enter_agent(&AgentKind::Pi),
            EnterOutcome::Cooling(cd) if cd.trial_in_flight && cd.remaining.is_zero()
        ));
        drop(guard);

        let mut input = base_input();
        input.allowed = vec![AgentKind::Pi, AgentKind::Agy];
        input.default_agent = Some(AgentKind::Pi);
        input.agents[0].healthy = false;
        input.agents[0].cooldown = Some(cooling("network", 0, 1, true));
        input.agents[1].healthy = false;
        input.agents[1].cooldown = Some(cooling("quota", 600, 1, false));
        let choice = route(&input, &DefaultDecider).unwrap();
        assert_eq!(choice.kind, AgentKind::Agy);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn b1_concurrent_trials_are_single_flight_and_escalation_skips_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = make_cfg(&["claude", "pi", "agy"], Some("pi"), 1);
        let claude = ScriptedAdapter::new(AgentKind::Claude);
        let pi = ScriptedAdapter::new(AgentKind::Pi);
        let agy = ScriptedAdapter::new(AgentKind::Agy);

        pi.set_handler(Arc::new(|_, tx| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(120)).await;
                let _ = tx.send(AgentEvent::TextDelta("pi ok".to_string())).await;
                Ok(TurnOutcome::default())
            })
        }));

        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Claude, claude);
        adapters.insert(AgentKind::Pi, pi.clone());
        adapters.insert(AgentKind::Agy, agy);
        let mgr = make_mgr(cfg.clone(), adapters, dir.path());

        mgr.health_cache().record_failure(&AgentKind::Pi, "network");
        tokio::time::sleep(Duration::from_millis(1050)).await;
        assert!(mgr.health_cache().is_trial_due(&AgentKind::Pi));

        let n = 16usize;
        let barrier = Arc::new(Barrier::new(n));
        let mut handles = Vec::new();
        for i in 0..n {
            let m = mgr.clone();
            let c = cfg.clone();
            let b = barrier.clone();
            handles.push(tokio::spawn(async move {
                b.wait().await;
                let (_tx, rx) = oneshot::channel();
                m.submit_turn(make_req(&c, &format!("par-{i}"), "hi", None), rx)
                    .await
            }));
        }
        for h in handles {
            assert!(h.await.unwrap().is_ok());
        }
        assert_eq!(pi.max_concurrent.load(Ordering::SeqCst), 1);

        // Escalation must skip pi when pi already has a trial in flight.
        let dir2 = tempfile::tempdir().unwrap();
        let cfg2 = make_cfg(&["claude", "pi", "agy"], Some("claude"), 1);
        let claude2 = ScriptedAdapter::new(AgentKind::Claude);
        let pi2 = ScriptedAdapter::new(AgentKind::Pi);
        let agy2 = ScriptedAdapter::new(AgentKind::Agy);
        let ce2 = Arc::new(Notify::new());
        let cr2 = Arc::new(Notify::new());
        {
            let ce = ce2.clone();
            let cr = cr2.clone();
            claude2.set_handler(Arc::new(move |_, _| {
                let ce = ce.clone();
                let cr = cr.clone();
                Box::pin(async move {
                    ce.notify_one();
                    cr.notified().await;
                    Err("503 Service Unavailable".into())
                })
            }));
        }
        let mut adapters2: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters2.insert(AgentKind::Claude, claude2);
        adapters2.insert(AgentKind::Pi, pi2.clone());
        adapters2.insert(AgentKind::Agy, agy2.clone());
        let mgr2 = make_mgr(cfg2.clone(), adapters2, dir2.path());
        mgr2.health_cache().record_failure(&AgentKind::Pi, "network");
        tokio::time::sleep(Duration::from_millis(1050)).await;
        let m2 = mgr2.clone();
        let c2 = cfg2.clone();
        let esc = tokio::spawn(async move {
            let (_tx, rx) = oneshot::channel();
            m2.submit_turn(make_req(&c2, "esc-1", "hi", None), rx).await
        });
        ce2.notified().await;
        let _pi_guard = mgr2
            .health_cache()
            .try_claim_trial(&AgentKind::Pi)
            .expect("claim pi trial");
        cr2.notify_one();
        assert!(esc.await.unwrap().is_ok());
        assert_eq!(pi2.send_calls.load(Ordering::SeqCst), 0);
        assert_eq!(agy2.send_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn b2_and_b3_attempt_start_ordering_and_wave_deduplication() {
        let (now, clock) = fake_clock(Instant::now());
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);

        // Two attempts start in wave 0 (before the cooldown).
        let t0 = *now.lock().unwrap();
        let wave0 = cache.next_seq();
        // Attempt B fails at t1 = t0 + 1s with network (60s).
        *now.lock().unwrap() = t0 + Duration::from_secs(1);
        assert!(cache.record_failure_seq(&AgentKind::Pi, "network", wave0));
        let cd = cache.cooldown_info(&AgentKind::Pi).unwrap();
        assert_eq!(cd.code, "network");
        assert_eq!(cd.count, 1);
        assert_eq!(cd.remaining, Duration::from_secs(60));

        // Attempt A (same wave) fails with network -> must NOT double count/duration.
        assert!(cache.record_failure_seq(&AgentKind::Pi, "network", wave0));
        let cd = cache.cooldown_info(&AgentKind::Pi).unwrap();
        assert_eq!(cd.code, "network");
        assert_eq!(cd.count, 1);
        assert_eq!(cd.remaining, Duration::from_secs(60));

        // Attempt C (same wave) fails with quota -> upgrades code/deadline, keeps count=1.
        assert!(cache.record_failure_seq(&AgentKind::Pi, "quota", wave0));
        let cd = cache.cooldown_info(&AgentKind::Pi).unwrap();
        assert_eq!(cd.code, "quota");
        assert_eq!(cd.count, 1);
        assert_eq!(cd.remaining, Duration::from_secs(900));

        // Late success from wave 0 must NOT clear the newer cooldown.
        cache.record_success_seq(&AgentKind::Pi, wave0);
        assert!(cache.cooldown_info(&AgentKind::Pi).is_some());

        // Advance past cooldown, trial starts and succeeds -> clears cooldown.
        *now.lock().unwrap() = t0 + Duration::from_secs(901);
        let guard = cache.try_claim_trial(&AgentKind::Pi).expect("trial");
        guard.finish_success();
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());

        // Late failure from pre-recovery attempt must NOT re-cool.
        assert!(!cache.record_failure_seq(&AgentKind::Pi, "network", wave0));
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b2_stale_trial_success_does_not_clear_override_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = make_cfg(&["pi", "agy"], Some("pi"), 1);
        let pi = ScriptedAdapter::new(AgentKind::Pi);
        let agy = ScriptedAdapter::new(AgentKind::Agy);

        let trial_entered = Arc::new(Notify::new());
        let trial_release = Arc::new(Notify::new());
        let is_trial = Arc::new(AtomicBool::new(true));
        {
            let te = trial_entered.clone();
            let tr = trial_release.clone();
            let fl = is_trial.clone();
            pi.set_handler(Arc::new(move |_, tx| {
                let te = te.clone();
                let tr = tr.clone();
                let fl = fl.clone();
                Box::pin(async move {
                    if fl.swap(false, Ordering::SeqCst) {
                        te.notify_one();
                        tr.notified().await;
                        let _ = tx.send(AgentEvent::TextDelta("trial ok".to_string())).await;
                        Ok(TurnOutcome::default())
                    } else {
                        Err("HTTP 402 insufficient credits".into())
                    }
                })
            }));
        }

        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Pi, pi);
        adapters.insert(AgentKind::Agy, agy);
        let mgr = make_mgr(cfg.clone(), adapters, dir.path());

        mgr.health_cache().record_failure(&AgentKind::Pi, "network");
        tokio::time::sleep(Duration::from_millis(1050)).await;

        let m = mgr.clone();
        let c = cfg.clone();
        let trial = tokio::spawn(async move {
            let (_tx, rx) = oneshot::channel();
            m.submit_turn(make_req(&c, "trial", "hi", None), rx).await
        });
        trial_entered.notified().await;

        let (_tx, rx) = oneshot::channel();
        assert!(
            mgr.submit_turn(make_req(&cfg, "ov", "fail", Some(AgentKind::Pi)), rx)
                .await
                .is_err()
        );
        trial_release.notify_one();
        assert!(trial.await.unwrap().is_ok());

        let cd = mgr
            .health_cache()
            .cooldown_info(&AgentKind::Pi)
            .expect("newer quota cooldown must remain");
        assert_eq!(cd.code, "quota");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b4_all_cooling_escalation_tries_other_agent() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = make_cfg(&["pi", "agy"], Some("pi"), 7200);
        let pi = ScriptedAdapter::new(AgentKind::Pi);
        let agy = ScriptedAdapter::new(AgentKind::Agy);
        agy.set_handler(Arc::new(|_, _| {
            Box::pin(async { Err("network connection reset".into()) })
        }));

        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Pi, pi.clone());
        adapters.insert(AgentKind::Agy, agy);
        let mgr = make_mgr(cfg.clone(), adapters, dir.path());

        mgr.health_cache().record_failure(&AgentKind::Pi, "quota");
        mgr.health_cache().record_failure(&AgentKind::Agy, "network");

        let (_tx, rx) = oneshot::channel();
        assert!(
            mgr.submit_turn(make_req(&cfg, "all-cd", "hi", None), rx)
                .await
                .is_ok()
        );
        assert_eq!(pi.send_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn b5_persisted_ends_at_clamped_and_expired_entries_not_repersisted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(COOLDOWNS_FILENAME);
        let t0 = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let (mono, mono_clock) = fake_clock(Instant::now());
        let (wall, wall_clock) = fake_wall_clock(t0);

        let far = 1_800_000_000u64 + 31_536_000_000;
        std::fs::write(
            &path,
            format!(r#"{{"pi":{{"code":"other","count":1,"ends_at":{far}}}}}"#),
        )
        .unwrap();

        let cache = HealthCache::with_persistence(
            Duration::from_secs(30),
            CooldownConfig {
                enabled: true,
                max_duration: Duration::from_secs(i64::MAX as u64),
            },
            mono_clock.clone(),
            wall_clock.clone(),
            path.clone(),
        );
        assert!(
            cache.cooldown_info(&AgentKind::Pi).unwrap().remaining <= Duration::from_secs(300),
            "other must clamp to 300s code_max even with huge config cap"
        );

        *mono.lock().unwrap() += Duration::from_secs(400);
        *wall.lock().unwrap() += Duration::from_secs(400);
        cache.record_failure(&AgentKind::Agy, "network");

        let restarted = HealthCache::with_persistence(
            Duration::from_secs(30),
            CooldownConfig::default(),
            mono_clock,
            wall_clock,
            path,
        );
        assert!(restarted.cooldown_info(&AgentKind::Pi).is_none());
        assert!(restarted.cooldown_info(&AgentKind::Agy).is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sf1_repair_turn_agent_error_records_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = make_cfg(&["pi", "agy"], Some("pi"), 7200);
        let pi = ScriptedAdapter::new(AgentKind::Pi);
        let agy = ScriptedAdapter::new(AgentKind::Agy);
        let step = Arc::new(AtomicUsize::new(0));
        {
            let st = step.clone();
            pi.set_handler(Arc::new(move |_, tx| {
                let st = st.clone();
                Box::pin(async move {
                    if st.fetch_add(1, Ordering::SeqCst) == 0 {
                        let _ = tx
                            .send(AgentEvent::TextDelta(
                                "```tool_call\n{not valid json\n```".to_string(),
                            ))
                            .await;
                        Ok(TurnOutcome::default())
                    } else {
                        Err("HTTP 402 insufficient credits".into())
                    }
                })
            }));
        }

        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Pi, pi.clone());
        adapters.insert(AgentKind::Agy, agy);
        let mgr = make_mgr(cfg.clone(), adapters, dir.path());

        let profile = Arc::new(cfg.profiles["test"].clone());
        let messages = vec![json!({"role": "user", "content": "call tool"})];
        let raw_request = json!({
            "model": "orion",
            "stream": false,
            "messages": messages,
            "tools": [{
                "type": "function",
                "function": {
                    "name": "ping",
                    "description": "ping",
                    "parameters": {"type": "object", "properties": {}}
                }
            }],
            "tool_choice": "required"
        });
        let req = TurnRequest {
            key: ConversationKey {
                profile: "test".to_string(),
                key: "fix:repair".to_string(),
            },
            profile_name: "test".to_string(),
            profile,
            policy: PolicyLevel::None,
            model: "orion".to_string(),
            agent_override: None,
            raw_request,
            messages,
            stream: false,
            include_usage: false,
        };
        let (_tx, rx) = oneshot::channel();
        assert!(mgr.submit_turn(req, rx).await.is_err());
        assert_eq!(pi.send_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            mgr.health_cache().cooldown_info(&AgentKind::Pi).unwrap().code,
            "quota"
        );
    }

    #[test]
    fn sf2_read_active_cooldowns_caps_size_names_and_code_max() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let now_secs = now.duration_since(UNIX_EPOCH).unwrap().as_secs();

        let huge = dir.path().join("huge.json");
        let mut payload = vec![b' '; 70 * 1024];
        payload.extend_from_slice(
            format!(
                r#"{{"pi":{{"code":"quota","count":1,"ends_at":{}}}}}"#,
                now_secs + 600
            )
            .as_bytes(),
        );
        std::fs::write(&huge, payload).unwrap();
        assert!(read_active_cooldowns(&huge, now).is_empty());

        let bad = dir.path().join("bad.json");
        let far = now_secs + 10_000_000;
        std::fs::write(
            &bad,
            format!(
                r#"{{"evil\nname":{{"code":"quota","count":1,"ends_at":{far}}},"pi":{{"code":"other","count":1,"ends_at":{far}}}}}"#
            ),
        )
        .unwrap();
        let loaded = read_active_cooldowns(&bad, now);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].0, "pi");
        assert_eq!(loaded[0].2, Duration::from_secs(300));
    }

    #[test]
    fn n2_format_remaining_rounds_subsecond_and_near_hour() {
        assert_eq!(format_remaining(Duration::ZERO), "0s");
        assert_eq!(format_remaining(Duration::from_millis(1)), "1s");
        assert_eq!(format_remaining(Duration::from_millis(999)), "1s");
        assert_eq!(format_remaining(Duration::from_secs(59)), "59s");
        assert_eq!(format_remaining(Duration::from_secs(60)), "1m");
        assert_eq!(format_remaining(Duration::from_secs(3540)), "59m");
        assert_eq!(format_remaining(Duration::from_secs(3541)), "1h");
        assert_eq!(format_remaining(Duration::from_secs(3599)), "1h");
        assert_eq!(format_remaining(Duration::from_secs(3600)), "1h");
        assert_eq!(format_remaining(Duration::from_secs(4320)), "1h 12m");
    }

    #[test]
    fn n3_all_cooling_skipped_list_includes_default_after_chosen() {
        let mut input = base_input();
        input.allowed = vec![AgentKind::Pi, AgentKind::Agy];
        input.default_agent = Some(AgentKind::Agy);
        input.agents[0].healthy = false;
        input.agents[0].cooldown = Some(cooling("network", 60, 1, false));
        input.agents[1].healthy = false;
        input.agents[1].cooldown = Some(cooling("quota", 900, 1, false));
        let choice = route(&input, &DefaultDecider).unwrap();
        assert_eq!(choice.kind, AgentKind::Pi);
        assert_eq!(
            choice.skipped_cooling,
            vec![SkippedCooling {
                kind: AgentKind::Agy,
                code: "quota".to_string(),
            }]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn n4_claude_with_fake_only_never_cools_claude() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = make_cfg(&["claude", "fake"], Some("claude"), 7200);
        let claude = ScriptedAdapter::new(AgentKind::Claude);
        claude.set_handler(Arc::new(|_, _| {
            Box::pin(async { Err("HTTP 402 insufficient credits".into()) })
        }));
        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Claude, claude);
        adapters.insert(AgentKind::Fake, Arc::new(FakeAdapter::default()));
        let mgr = make_mgr(cfg.clone(), adapters, dir.path());

        let (_tx, rx) = oneshot::channel();
        assert!(
            mgr.submit_turn(make_req(&cfg, "n4-1", "hi", None), rx)
                .await
                .is_err()
        );
        assert!(mgr.health_cache().cooldown_info(&AgentKind::Claude).is_none());
    }

    #[test]
    fn rework_enter_agent_count_releases_on_drop_and_panic() {
        use gateway::router::{EntryMode, EntryResult};

        let (now, clock) = fake_clock(Instant::now());
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);
        cache.record_failure(&AgentKind::Pi, "network");
        *now.lock().unwrap() += Duration::from_secs(60);

        let g1 = match cache.enter_agent(&AgentKind::Pi, EntryMode::ClaimIfDue) {
            EntryResult::Entered(g) => g,
            EntryResult::Cooling(_) => panic!("expected trial claim"),
        };
        assert!(g1.is_trial());
        assert!(cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);

        // Second request via AllowCooling shares the entry and increments trials_in_flight to 2.
        let g2 = match cache.enter_agent(&AgentKind::Pi, EntryMode::AllowCooling) {
            EntryResult::Entered(g) => g,
            EntryResult::Cooling(_) => panic!("AllowCooling must enter"),
        };
        assert!(cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);

        // Dropping g1 leaves g2 holding the slot (count: 2 -> 1).
        drop(g1);
        assert!(cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);
        assert!(!cache.is_trial_due(&AgentKind::Pi));

        // Panic while holding g2 releases the slot (count: 1 -> 0).
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _moved = g2;
            panic!("boom");
        }));
        assert!(res.is_err());
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());
        assert!(cache.is_trial_due(&AgentKind::Pi));
    }

    #[test]
    fn rework_b2_2_stale_failure_after_expiry_ignored_and_preserves_trial() {
        let t0 = Instant::now();
        let (now, clock) = fake_clock(t0);
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);

        let seq_a = cache.next_seq();
        *now.lock().unwrap() = t0 + Duration::from_secs(1);
        let seq_b = cache.next_seq();
        cache.record_failure_seq(&AgentKind::Pi, "network", seq_b);

        *now.lock().unwrap() = t0 + Duration::from_secs(62);
        let trial_guard = cache.try_claim_trial(&AgentKind::Pi).expect("trial");

        // Stale pre-cooldown failure arriving after expiry must be ignored completely.
        *now.lock().unwrap() = t0 + Duration::from_secs(65);
        assert!(!cache.record_failure_seq(&AgentKind::Pi, "network", seq_a));
        assert!(!cache.record_failure_seq(&AgentKind::Pi, "quota", seq_a));
        let cd = cache.cooldown_info(&AgentKind::Pi).expect("trial still active");
        assert_eq!(cd.code, "network");
        assert_eq!(cd.count, 1);
        assert!(cd.trial_in_flight);

        // Live trial recovery still succeeds cleanly.
        *now.lock().unwrap() = t0 + Duration::from_secs(66);
        trial_guard.finish_success();
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());
    }

    #[test]
    fn rework_sf1_2_same_outage_upgrade_anchored_no_downgrade_no_repersist() {
        let dir = tempfile::tempdir().unwrap();
        let persist = dir.path().join(COOLDOWNS_FILENAME);
        let t0 = Instant::now();
        let w0 = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let (now, clock) = fake_clock(t0);
        let (wall, wall_clock) = fake_wall_clock(w0);
        let cache = HealthCache::with_persistence(
            Duration::from_secs(30),
            CooldownConfig::default(),
            clock,
            wall_clock,
            persist.clone(),
        );

        let wave0 = cache.next_seq();
        *now.lock().unwrap() = t0 + Duration::from_secs(1);
        *wall.lock().unwrap() = w0 + Duration::from_secs(1);
        cache.record_failure_seq(&AgentKind::Pi, "quota", wave0);
        let disk_after_quota = std::fs::read_to_string(&persist).unwrap();

        let override_seq = cache.next_seq();

        // Stale weaker failure late in the window must not downgrade or shift start.
        *now.lock().unwrap() = t0 + Duration::from_secs(860);
        *wall.lock().unwrap() = w0 + Duration::from_secs(860);
        cache.record_failure_seq(&AgentKind::Pi, "network", wave0);
        let cd = cache.cooldown_info(&AgentKind::Pi).unwrap();
        assert_eq!(cd.code, "quota");
        assert_eq!(cd.remaining, Duration::from_secs(41));
        assert_eq!(std::fs::read_to_string(&persist).unwrap(), disk_after_quota);

        // Override started after the first failure still clears the cooldown.
        *now.lock().unwrap() = t0 + Duration::from_secs(861);
        cache.record_success_seq(&AgentKind::Pi, override_seq);
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());

        // Same-outage stronger upgrade anchors at original start and keeps count=1.
        let agy_wave = cache.next_seq();
        *now.lock().unwrap() = t0 + Duration::from_secs(1000);
        *wall.lock().unwrap() = w0 + Duration::from_secs(1000);
        cache.record_failure_seq(&AgentKind::Agy, "network", agy_wave);
        let disk_net = std::fs::read_to_string(&persist).unwrap();
        *now.lock().unwrap() = t0 + Duration::from_secs(1010);
        *wall.lock().unwrap() = w0 + Duration::from_secs(1010);
        cache.record_failure_seq(&AgentKind::Agy, "provider_error", agy_wave);
        assert_eq!(std::fs::read_to_string(&persist).unwrap(), disk_net);
        *now.lock().unwrap() = t0 + Duration::from_secs(1020);
        *wall.lock().unwrap() = w0 + Duration::from_secs(1020);
        cache.record_failure_seq(&AgentKind::Agy, "quota", agy_wave);
        let cd_agy = cache.cooldown_info(&AgentKind::Agy).unwrap();
        assert_eq!(cd_agy.code, "quota");
        assert_eq!(cd_agy.count, 1);
        // Anchored at t=1000: 1000 + 900 - 1020 = 880s.
        assert_eq!(cd_agy.remaining, Duration::from_secs(880));
    }

    #[test]
    fn rework_sf2_2_equal_timestamp_never_clears_brand_new_cooldown() {
        let t0 = Instant::now();
        let (now, clock) = fake_clock(t0);
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);

        let attempt_a = cache.next_seq();
        assert!(matches!(
            cache.try_enter_agent(&AgentKind::Pi),
            EnterOutcome::Ready
        ));
        // Failure at the exact same Instant t0.
        let attempt_b = cache.next_seq();
        cache.record_failure_seq(&AgentKind::Pi, "quota", attempt_b);
        assert!(cache.cooldown_info(&AgentKind::Pi).is_some());

        *now.lock().unwrap() = t0 + Duration::from_secs(5);
        cache.record_success_seq(&AgentKind::Pi, attempt_a);
        assert!(cache.cooldown_info(&AgentKind::Pi).is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rework_b3_2_and_n2_2_claude_fake_profile_behaviour() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"
[gateway]
agent_cooldown = true
agent_cooldown_max_seconds = 900

[server]
bind = "127.0.0.1"
port = 0
max_resident_agents = 16

[profiles.multi]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["claude", "pi"]
default_agent = "claude"
deadline_seconds = 30

[profiles.dev]
token = "fedcba9876543210fedcba9876543210"
allowed_agents = ["claude", "fake"]
default_agent = "claude"
deadline_seconds = 30

[agents.claude]
[agents.pi]
[agents.fake]
"#;
        let cfg = Config::load_from_str(toml).expect("valid config");
        cfg.validate().expect("validated");

        let claude = ScriptedAdapter::new(AgentKind::Claude);
        let pi = ScriptedAdapter::new(AgentKind::Pi);
        let fake = Arc::new(FakeAdapter::default());
        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Claude, claude.clone());
        adapters.insert(AgentKind::Pi, pi);
        adapters.insert(AgentKind::Fake, fake);
        let mgr = make_mgr(cfg.clone(), adapters, dir.path());

        let req_for = |profile: &str, id: &str, ov: Option<AgentKind>| {
            let p = Arc::new(cfg.profiles[profile].clone());
            let messages = vec![json!({"role": "user", "content": "hi"})];
            let raw_request = json!({"model": "orion", "stream": false, "messages": messages});
            TurnRequest {
                key: ConversationKey {
                    profile: profile.to_string(),
                    key: format!("rework:{id}"),
                },
                profile_name: profile.to_string(),
                profile: p,
                policy: PolicyLevel::None,
                model: "orion".to_string(),
                agent_override: ov,
                raw_request,
                messages,
                stream: false,
                include_usage: false,
            }
        };

        // Cool claude from multi profile.
        claude.set_handler(Arc::new(|_, _| {
            Box::pin(async { Err("HTTP 402 insufficient credits".into()) })
        }));
        let (_c1, rx1) = oneshot::channel();
        assert!(mgr.submit_turn(req_for("multi", "m1", None), rx1).await.is_ok());
        assert!(mgr.health_cache().cooldown_info(&AgentKind::Claude).is_some());

        // B3-2: dev profile ([claude, fake]) picks cooling claude instead of 503, and does not
        // clear or change multi's cooldown.
        claude.set_handler(Arc::new(|_, tx| {
            Box::pin(async move {
                let _ = tx.send(AgentEvent::TextDelta("ok".to_string())).await;
                Ok(TurnOutcome::default())
            })
        }));
        let (_c2, rx2) = oneshot::channel();
        assert!(mgr.submit_turn(req_for("dev", "d1", None), rx2).await.is_ok());
        assert!(mgr.health_cache().cooldown_info(&AgentKind::Claude).is_some());

        // N2-2: explicit orion/fake override on [claude, fake] never records cooldowns.
        let (_c3, rx3) = oneshot::channel();
        assert!(
            mgr.submit_turn(req_for("dev", "d2", Some(AgentKind::Fake)), rx3)
                .await
                .is_ok()
        );
        assert!(mgr.health_cache().cooldown_info(&AgentKind::Fake).is_none());
        assert!(mgr.health_cache().cooldown_info(&AgentKind::Claude).is_some());

        // Clear cooldown, mark claude genuinely unhealthy -> dev still refuses with 503.
        mgr.health_cache().record_success(&AgentKind::Claude);
        mgr.health_cache().mark_unhealthy(&AgentKind::Claude);
        let (_c4, rx4) = oneshot::channel();
        let err = mgr.submit_turn(req_for("dev", "d3", None), rx4).await;
        assert!(matches!(err, Err((status, _)) if status == axum::http::StatusCode::SERVICE_UNAVAILABLE));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn rework_b1_2_all_cooling_fallback_tracks_count_until_last_guard_drops() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = make_cfg(&["pi", "agy"], Some("pi"), 1);
        let pi = ScriptedAdapter::new(AgentKind::Pi);
        let agy = ScriptedAdapter::new(AgentKind::Agy);
        let ends = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 1;
        std::fs::write(
            dir.path().join(COOLDOWNS_FILENAME),
            serde_json::to_string(&json!({
                "pi": { "code": "network", "count": 1, "ends_at": ends },
                "agy": { "code": "network", "count": 1, "ends_at": ends }
            }))
            .unwrap(),
        )
        .unwrap();
        let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
        adapters.insert(AgentKind::Pi, pi.clone());
        adapters.insert(AgentKind::Agy, agy.clone());
        let mgr = Arc::new(make_mgr(cfg.clone(), adapters, dir.path()));
        tokio::time::sleep(Duration::from_millis(1200)).await;

        let pi_e1 = Arc::new(Notify::new());
        let pi_r1 = Arc::new(Notify::new());
        let pi_e3 = Arc::new(Notify::new());
        let pi_r3 = Arc::new(Notify::new());
        let pi_e4 = Arc::new(Notify::new());
        let pi_r4 = Arc::new(Notify::new());
        {
            let (e1, r1, e3, r3, e4, r4) = (
                pi_e1.clone(),
                pi_r1.clone(),
                pi_e3.clone(),
                pi_r3.clone(),
                pi_e4.clone(),
                pi_r4.clone(),
            );
            pi.set_handler(Arc::new(move |turn, tx| {
                let (e1, r1, e3, r3, e4, r4) = (
                    e1.clone(),
                    r1.clone(),
                    e3.clone(),
                    r3.clone(),
                    e4.clone(),
                    r4.clone(),
                );
                Box::pin(async move {
                    if turn.prompt.contains("C1") {
                        e1.notify_one();
                        r1.notified().await;
                    } else if turn.prompt.contains("C3") {
                        e3.notify_one();
                        r3.notified().await;
                    } else if turn.prompt.contains("C4") {
                        e4.notify_one();
                        r4.notified().await;
                    }
                    let _ = tx.send(AgentEvent::TextDelta("ok".to_string())).await;
                    Ok(TurnOutcome::default())
                })
            }));
        }
        let agy_e2 = Arc::new(Notify::new());
        let agy_r2 = Arc::new(Notify::new());
        {
            let (e2, r2) = (agy_e2.clone(), agy_r2.clone());
            agy.set_handler(Arc::new(move |turn, tx| {
                let (e2, r2) = (e2.clone(), r2.clone());
                Box::pin(async move {
                    if turn.prompt.contains("C2") {
                        e2.notify_one();
                        r2.notified().await;
                    }
                    let _ = tx.send(AgentEvent::TextDelta("ok".to_string())).await;
                    Ok(TurnOutcome::default())
                })
            }));
        }

        let (c1, rx1) = oneshot::channel();
        let h1 = tokio::spawn({
            let (m, c) = (mgr.clone(), cfg.clone());
            async move { m.submit_turn(make_req(&c, "c1", "C1", None), rx1).await }
        });
        pi_e1.notified().await;
        let (_c2, rx2) = oneshot::channel();
        let h2 = tokio::spawn({
            let (m, c) = (mgr.clone(), cfg.clone());
            async move { m.submit_turn(make_req(&c, "c2", "C2", None), rx2).await }
        });
        agy_e2.notified().await;
        let (_c3, rx3) = oneshot::channel();
        let h3 = tokio::spawn({
            let (m, c) = (mgr.clone(), cfg.clone());
            async move { m.submit_turn(make_req(&c, "c3", "C3", None), rx3).await }
        });
        pi_e3.notified().await;

        drop(c1);
        pi_r1.notify_one();
        let _ = h1.await;
        agy_r2.notify_one();
        assert!(h2.await.unwrap().is_ok());

        for _ in 0..40 {
            if pi.in_flight.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pi.in_flight.load(Ordering::SeqCst), 1);

        let (_c4, rx4) = oneshot::channel();
        let h4 = tokio::spawn({
            let (m, c) = (mgr.clone(), cfg.clone());
            async move { m.submit_turn(make_req(&c, "c4", "C4", None), rx4).await }
        });
        let landed_on_pi = tokio::time::timeout(Duration::from_millis(300), pi_e4.notified())
            .await
            .is_ok();
        pi_r3.notify_one();
        pi_r4.notify_one();
        let _ = h3.await;
        let _ = h4.await;
        assert!(!landed_on_pi);
    }

    #[test]
    fn fix3_b1_3_generation_never_reused_across_cooldown_cycles() {
        use gateway::router::{EntryMode, EntryResult};

        let t0 = Instant::now();
        let w0 = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let dir = tempfile::tempdir().unwrap();
        let persist = dir.path().join(COOLDOWNS_FILENAME);
        std::fs::write(
            &persist,
            serde_json::to_string(&json!({
                "pi": { "code": "network", "count": 1, "ends_at": 1_800_000_060 }
            }))
            .unwrap(),
        )
        .unwrap();

        let (now, clock) = fake_clock(t0);
        let (_wall, wall_clock) = fake_wall_clock(w0);
        let cache = HealthCache::with_persistence(
            Duration::from_secs(30),
            CooldownConfig::default(),
            clock,
            wall_clock,
            persist,
        );

        // Cycle 0 (from load_persisted): expire and claim g_loaded.
        *now.lock().unwrap() = t0 + Duration::from_secs(60);
        let g_loaded = cache.try_claim_trial(&AgentKind::Pi).expect("loaded trial");

        // Override clears cycle 0; cycle 1 starts and expires; claim g1.
        cache.record_success(&AgentKind::Pi);
        cache.record_failure(&AgentKind::Pi, "network");
        *now.lock().unwrap() = t0 + Duration::from_secs(120);
        let g1 = cache.try_claim_trial(&AgentKind::Pi).expect("cycle 1 trial");

        // Override clears cycle 1; cycle 2 starts and expires; claim g2.
        cache.record_success(&AgentKind::Pi);
        cache.record_failure(&AgentKind::Pi, "network");
        *now.lock().unwrap() = t0 + Duration::from_secs(180);
        let g2 = cache.try_claim_trial(&AgentKind::Pi).expect("cycle 2 trial");
        assert!(cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);

        // Dropping stale g_loaded and calling finish_success on stale g1 must not touch cycle 2.
        drop(g_loaded);
        assert!(cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);
        assert!(!cache.is_trial_due(&AgentKind::Pi));
        assert!(cache.try_claim_trial(&AgentKind::Pi).is_none());

        g1.finish_success();
        let cd = cache
            .cooldown_info(&AgentKind::Pi)
            .expect("cycle 2 still present");
        assert!(cd.trial_in_flight);
        assert!(!cache.is_trial_due(&AgentKind::Pi));
        assert!(cache.try_claim_trial(&AgentKind::Pi).is_none());

        // Same check on Drop path for a stale guard from cycle 2 against cycle 3.
        cache.record_success(&AgentKind::Pi);
        cache.record_failure(&AgentKind::Pi, "network");
        *now.lock().unwrap() = t0 + Duration::from_secs(240);
        let g3 = match cache.enter_agent(&AgentKind::Pi, EntryMode::ClaimIfDue) {
            EntryResult::Entered(g) => g,
            EntryResult::Cooling(_) => panic!("expected cycle 3 trial"),
        };
        drop(g2);
        assert!(cache.cooldown_info(&AgentKind::Pi).unwrap().trial_in_flight);
        assert!(cache.try_claim_trial(&AgentKind::Pi).is_none());

        // Dropping the real owner g3 frees cycle 3's slot.
        drop(g3);
        assert!(cache.is_trial_due(&AgentKind::Pi));
    }

    #[test]
    fn fix3_sf1_3_trial_guard_finish_success_records_seq_when_already_cleared() {
        use gateway::router::{EntryMode, EntryResult};

        let t0 = Instant::now();
        let (_now, clock) = fake_clock(t0);
        let cache = HealthCache::with_config(Duration::from_secs(30), CooldownConfig::default(), clock);

        cache.record_failure(&AgentKind::Pi, "network");
        let enter_cooling = || match cache.enter_agent(&AgentKind::Pi, EntryMode::AllowCooling) {
            EntryResult::Entered(g) => g,
            EntryResult::Cooling(_) => panic!("AllowCooling must enter"),
        };
        let g_a = enter_cooling();
        let g_b = enter_cooling();
        let g_c = enter_cooling();
        let seq_b = g_b.seq();
        assert!(g_a.seq() < seq_b && seq_b < g_c.seq());

        // g_a clears the cooldown; g_c (newest) then succeeds while no cooldown entry is present.
        g_a.finish_success();
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());
        g_c.finish_success();

        // Older concurrent failure g_b must be ignored because g_c recorded a newer success seq.
        assert!(!cache.record_failure_seq(&AgentKind::Pi, "quota", seq_b));
        assert!(cache.cooldown_info(&AgentKind::Pi).is_none());
        drop(g_b);

        // Stale TrialGuard::finish_success() older than a newer cooldown must neither clear nor
        // decrement the newer cooldown's in-flight count.
        cache.record_failure(&AgentKind::Pi, "network");
        let g_old = enter_cooling();
        cache.record_success(&AgentKind::Pi);
        cache.record_failure(&AgentKind::Pi, "quota");
        let g_new = enter_cooling();
        g_old.finish_success();
        let cd = cache
            .cooldown_info(&AgentKind::Pi)
            .expect("newer cooldown intact");
        assert_eq!(cd.code, "quota");
        assert!(cd.trial_in_flight);
        drop(g_new);
    }

    #[test]
    fn fix3_n1_3_allow_cooling_if_idle_is_atomic() {
        use gateway::router::{EntryMode, EntryResult};

        let t0 = Instant::now();
        let (now, clock) = fake_clock(t0);
        let cache = Arc::new(HealthCache::with_config(
            Duration::from_secs(30),
            CooldownConfig::default(),
            clock,
        ));

        // No cooldown: enters immediately with is_trial = false.
        let g_ready = match cache.enter_agent(&AgentKind::Pi, EntryMode::AllowCoolingIfIdle) {
            EntryResult::Entered(g) => g,
            EntryResult::Cooling(_) => panic!("ready agent must enter"),
        };
        assert!(!g_ready.is_trial());
        drop(g_ready);

        // Actively cooling and idle: enters once, second caller sees Cooling(trial_in_flight=true).
        cache.record_failure(&AgentKind::Pi, "quota");
        let g1 = match cache.enter_agent(&AgentKind::Pi, EntryMode::AllowCoolingIfIdle) {
            EntryResult::Entered(g) => g,
            EntryResult::Cooling(_) => panic!("idle cooling agent must enter"),
        };
        assert!(!g1.is_trial());
        match cache.enter_agent(&AgentKind::Pi, EntryMode::AllowCoolingIfIdle) {
            EntryResult::Cooling(cd) => assert!(cd.trial_in_flight),
            EntryResult::Entered(_) => panic!("busy cooling agent must not enter"),
        }
        drop(g1);

        // Expired and idle: enters with is_trial = true; concurrent race lets exactly one enter.
        *now.lock().unwrap() = t0 + Duration::from_secs(900);
        let n = 8;
        let barrier = Arc::new(std::sync::Barrier::new(n));
        let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let busy = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..n {
            let (c, b, e, r) = (cache.clone(), barrier.clone(), entered.clone(), busy.clone());
            handles.push(std::thread::spawn(move || {
                b.wait();
                match c.enter_agent(&AgentKind::Pi, EntryMode::AllowCoolingIfIdle) {
                    EntryResult::Entered(g) => {
                        assert!(g.is_trial());
                        e.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(20));
                        drop(g);
                    }
                    EntryResult::Cooling(cd) => {
                        assert!(cd.trial_in_flight);
                        r.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert_eq!(busy.load(Ordering::SeqCst), n - 1);
        assert!(cache.is_trial_due(&AgentKind::Pi));
    }
}
