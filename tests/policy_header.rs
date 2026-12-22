//! Per-request tool policy narrowing over HTTP (`X-Gateway-Tool-Policy`; plan §4.1; brief #004
//! decision 4): ≤ the profile's → 200 with that policy reaching the agent, wider → 403
//! `policy_not_allowed`, `unrestricted` or anything else → 400.

mod support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use support::guard::ServerGuard;

use async_trait::async_trait;
use gateway::adapters::fake::FakeAdapter;
use gateway::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Health, SessionHandle, SessionSpec, TurnOutcome,
};
use gateway::config::{Config, ProfileConfig};
use gateway::policy::PolicyLevel;
use gateway::secret::Secret;
use tokio::sync::mpsc;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The fake agent, recording the tool policy of every session it starts.
#[derive(Clone, Default)]
struct Recording {
    inner: FakeAdapter,
    policies: Arc<Mutex<Vec<PolicyLevel>>>,
}

#[async_trait]
impl Adapter for Recording {
    fn kind(&self) -> AgentKind {
        AgentKind::Fake
    }
    async fn start(&self, spec: &SessionSpec) -> Result<SessionHandle, BoxError> {
        self.policies.lock().unwrap().push(spec.tool_policy);
        self.inner.start(spec).await
    }
    async fn send(
        &self,
        s: &SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, BoxError> {
        self.inner.send(s, turn, out).await
    }
    async fn cancel(&self, s: &SessionHandle) -> Result<(), BoxError> {
        self.inner.cancel(s).await
    }
    async fn stop(&self, s: SessionHandle) -> Result<(), BoxError> {
        self.inner.stop(s).await
    }
    async fn new_context(&self, s: &SessionHandle) -> Result<bool, BoxError> {
        self.inner.new_context(s).await
    }
    fn capabilities(&self) -> gateway::adapters::Capabilities {
        self.inner.capabilities()
    }
    async fn health(&self) -> Health {
        self.inner.health().await
    }
}

const TOKENS: [(&str, &str, PolicyLevel); 4] = [
    (
        "p_none",
        "none-token-0123456789abcdef0123456789ab",
        PolicyLevel::None,
    ),
    (
        "p_ro",
        "readonly-token-0123456789abcdef01234567",
        PolicyLevel::ReadOnly,
    ),
    (
        "p_all",
        "all-token-0123456789abcdef0123456789abcd",
        PolicyLevel::All,
    ),
    (
        "p_unr",
        "unrestricted-token-0123456789abcdef0123",
        PolicyLevel::Unrestricted,
    ),
];

async fn start() -> (String, Recording, ServerGuard) {
    let mut profiles = BTreeMap::new();
    for (name, token, policy) in TOKENS {
        profiles.insert(
            name.to_string(),
            ProfileConfig {
                token: Secret::new(token),
                tool_policy: policy,
                ..ProfileConfig::default()
            },
        );
    }
    let config = Config {
        profiles,
        ..Config::default()
    };
    config.validate().unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let rec = Recording::default();
    let temp_data = tempfile::tempdir().unwrap();
    let app = gateway::api::router_with_adapter_and_data_dir(
        config,
        Arc::new(rec.clone()),
        temp_data.path().to_path_buf(),
    );
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    (base, rec, ServerGuard::new(tx, temp_data))
}

async fn post(
    base: &str,
    token: &str,
    header: Option<&str>,
    stream: bool,
    content: &str,
) -> (u16, serde_json::Value) {
    let mut b = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(token)
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{"role": "user", "content": content}],
            "stream": stream
        }));
    if let Some(h) = header {
        b = b.header("X-Gateway-Tool-Policy", h);
    }
    let res = b.send().await.unwrap();
    let status = res.status().as_u16();
    let text = res.text().await.unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)),
    )
}

fn token(name: &str) -> &'static str {
    TOKENS
        .iter()
        .find(|(n, _, _)| *n == name)
        .map(|(_, t, _)| *t)
        .unwrap()
}

#[tokio::test]
async fn narrowing_at_or_below_the_profile_is_200_and_reaches_the_agent() {
    let (base, rec, _stop) = start().await;
    let cases = [
        ("p_ro", None, PolicyLevel::ReadOnly),
        ("p_ro", Some("read-only"), PolicyLevel::ReadOnly),
        ("p_ro", Some("none"), PolicyLevel::None),
        ("p_all", Some("all"), PolicyLevel::All),
        ("p_all", Some("read-only"), PolicyLevel::ReadOnly),
        ("p_all", Some("none"), PolicyLevel::None),
        ("p_none", Some("none"), PolicyLevel::None),
        ("p_none", None, PolicyLevel::None),
        ("p_unr", None, PolicyLevel::Unrestricted),
        ("p_unr", Some("all"), PolicyLevel::All),
    ];
    for (i, (profile, header, want)) in cases.into_iter().enumerate() {
        rec.policies.lock().unwrap().clear();
        let content = format!("hi {i}");
        let (status, body) = post(&base, token(profile), header, false, &content).await;
        assert_eq!(status, 200, "{profile} {header:?}: {body}");
        assert_eq!(
            body["choices"][0]["message"]["content"],
            format!("echo: {content}")
        );
        assert_eq!(*rec.policies.lock().unwrap(), vec![want], "{profile} {header:?}");
    }
    // Streaming takes the same path.
    rec.policies.lock().unwrap().clear();
    let (status, _) = post(&base, token("p_all"), Some("none"), true, "hi stream").await;
    assert_eq!(status, 200);
    assert_eq!(*rec.policies.lock().unwrap(), vec![PolicyLevel::None]);
}

#[tokio::test]
async fn wider_than_the_profile_is_403_policy_not_allowed() {
    let (base, rec, _stop) = start().await;
    for (profile, header) in [("p_ro", "all"), ("p_none", "read-only"), ("p_none", "all")] {
        for stream in [false, true] {
            let (status, body) = post(&base, token(profile), Some(header), stream, "hi").await;
            assert_eq!(status, 403, "{profile} {header}: {body}");
            assert_eq!(body["error"]["code"], "policy_not_allowed", "{body}");
        }
    }
    assert!(
        rec.policies.lock().unwrap().is_empty(),
        "no session starts on a refused request"
    );
}

#[tokio::test]
async fn unrestricted_or_any_other_value_is_400() {
    let (base, rec, _stop) = start().await;
    for profile in ["p_none", "p_ro", "p_all", "p_unr"] {
        for header in ["unrestricted", "full", "read_only", ""] {
            let (status, body) = post(&base, token(profile), Some(header), false, "hi").await;
            assert_eq!(status, 400, "{profile} '{header}': {body}");
            assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
            assert_eq!(body["error"]["code"], "invalid_request_error", "{body}");
        }
    }
    assert!(rec.policies.lock().unwrap().is_empty());
}
