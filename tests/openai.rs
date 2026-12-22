//! Port of zephium-bridge `test/openai.test.ts` (all 8 cases).

mod support;

use std::collections::BTreeMap;
use support::guard::ServerGuard;

use gateway::config::{Config, ConfigError, ProfileConfig, ServerConfig};
use gateway::secret::Secret;

const TEST_TOKEN: &str = "secret-test-token-0123456789abcdef";

async fn start_test_server(body_limit_mb: usize) -> (String, ServerGuard) {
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
            ..ProfileConfig::default()
        },
    );

    let config = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            body_limit_mb,
            ..ServerConfig::default()
        },
        profiles,
        ..Config::default()
    };

    let data = tempfile::tempdir().unwrap();
    let data_dir = data.path().to_path_buf();
    tokio::spawn(async move {
        let _ = gateway::serve_with_shutdown(config, data_dir, listener, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    (base_url, ServerGuard::new(shutdown_tx, data))
}

#[tokio::test]
async fn test_rejects_requests_without_authorization_header_with_401() {
    let (base_url, _shutdown) = start_test_server(32).await;
    let client = reqwest::Client::new();

    let res = client.get(format!("{base_url}/v1/models")).send().await.unwrap();

    assert_eq!(res.status(), 401);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["error"]["code"], "invalid_api_key");
}

#[tokio::test]
async fn test_rejects_requests_with_incorrect_bearer_token_with_401() {
    let (base_url, _shutdown) = start_test_server(32).await;
    let client = reqwest::Client::new();

    let res = client
        .get(format!("{base_url}/v1/models"))
        .header("Authorization", "Bearer wrong-token")
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

#[tokio::test]
async fn test_accepts_requests_with_valid_bearer_token_for_get_v1_models() {
    let (base_url, _shutdown) = start_test_server(32).await;
    let client = reqwest::Client::new();

    let res = client
        .get(format!("{base_url}/v1/models"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["object"], "list");
    assert!(body["data"].is_array());
    let models: Vec<String> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_string())
        .collect();
    assert!(models.contains(&"claude-code-bridge".to_string()));
}

#[tokio::test]
async fn test_also_supports_get_models_without_v1_prefix() {
    let (base_url, _shutdown) = start_test_server(32).await;
    let client = reqwest::Client::new();

    let res = client
        .get(format!("{base_url}/models"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let models: Vec<String> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_string())
        .collect();
    assert!(models.contains(&"claude-code-bridge".to_string()));
}

#[tokio::test]
async fn test_validates_request_body_for_chat_completions() {
    let (base_url, _shutdown) = start_test_server(32).await;
    let client = reqwest::Client::new();

    // 1. Missing messages
    let res1 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(serde_json::to_vec(&serde_json::json!({ "model": "claude-code-bridge" })).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(res1.status(), 400);
    let body1: serde_json::Value = res1.json().await.unwrap();
    assert!(body1["error"]["message"].as_str().unwrap().contains("messages"));

    // 2. Missing model
    let res2 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(
            serde_json::to_vec(&serde_json::json!({ "messages": [{ "role": "user", "content": "hi" }] }))
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(res2.status(), 400);
    let body2: serde_json::Value = res2.json().await.unwrap();
    assert!(body2["error"]["message"].as_str().unwrap().contains("model"));

    // 3. Invalid JSON
    let res3 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("Content-Type", "application/json")
        .body("not a json")
        .send()
        .await
        .unwrap();
    assert_eq!(res3.status(), 400);

    // 4. Malformed tools (missing function name)
    let res4 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(
            serde_json::to_vec(&serde_json::json!({
                "model": "claude-code-bridge",
                "messages": [{ "role": "user", "content": "hi" }],
                "tools": [{ "type": "function", "function": { "description": "missing name" } }]
            }))
            .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(res4.status(), 400);
    let body4: serde_json::Value = res4.json().await.unwrap();
    assert!(body4["error"]["message"].as_str().unwrap().contains("name"));
}

#[tokio::test]
async fn test_rejects_oversized_body_with_413_and_connection_close_l5() {
    // Test with server configured with 1 MiB limit, sending a 2 MiB payload
    let (base_url, _shutdown) = start_test_server(1).await;
    let client = reqwest::Client::new();

    let huge_buffer = vec![b'a'; 2 * 1024 * 1024];
    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(huge_buffer)
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 413);
    let conn_header = res
        .headers()
        .get("connection")
        .expect("connection header must be present")
        .to_str()
        .unwrap();
    assert_eq!(conn_header.to_lowercase(), "close");
}

#[test]
fn test_rejects_non_loopback_host_in_config() {
    let toml_0000 = r#"
[server]
bind = "0.0.0.0"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    assert!(matches!(
        Config::load_from_str(toml_0000),
        Err(ConfigError::NonLoopbackBind(_))
    ));

    let toml_lan = r#"
[server]
bind = "192.168.1.5"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    assert!(matches!(
        Config::load_from_str(toml_lan),
        Err(ConfigError::NonLoopbackBind(_))
    ));

    let toml_127 = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    assert_eq!(Config::load_from_str(toml_127).unwrap().server.bind, "127.0.0.1");

    let toml_localhost = r#"
[server]
bind = "localhost"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    assert_eq!(
        Config::load_from_str(toml_localhost).unwrap().server.bind,
        "localhost"
    );
}

#[tokio::test]
async fn test_returns_404_for_unknown_routes() {
    let (base_url, _shutdown) = start_test_server(32).await;
    let client = reqwest::Client::new();

    let res = client
        .get(format!("{base_url}/unknown/route"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 404);
}

/// #013: a non-default `[gateway] model_name` replaces `orion` in `/v1/models` and in chat.
#[tokio::test]
async fn test_non_default_model_name_in_models_and_chat() {
    let mut aliases = BTreeMap::new();
    aliases.insert("claude-code-bridge".to_string(), "nova".to_string());
    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TEST_TOKEN),
            allowed_agents: vec!["fake".to_string()],
            aliases,
            ..ProfileConfig::default()
        },
    );
    let config = Config {
        gateway: gateway::config::GatewayConfig {
            model_name: "nova".to_string(),
            ..gateway::config::GatewayConfig::default()
        },
        profiles,
        ..Config::default()
    };
    config.validate().unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let (_shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let data = tempfile::tempdir().unwrap();
    let data_dir = data.path().to_path_buf();
    tokio::spawn(async move {
        let _ = gateway::serve_with_shutdown(config, data_dir, listener, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });
    let client = reqwest::Client::new();

    let body: serde_json::Value = client
        .get(format!("{base_url}/v1/models"))
        .bearer_auth(TEST_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<&str> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["nova", "nova/fake", "claude-code-bridge"]);

    for (model, want) in [
        ("nova", 200),
        ("nova/fake", 200),
        ("claude-code-bridge", 200),
        ("orion", 404),
        ("orion/fake", 404),
    ] {
        let res = client
            .post(format!("{base_url}/v1/chat/completions"))
            .bearer_auth(TEST_TOKEN)
            .json(&serde_json::json!({
                "model": model,
                "messages": [{"role": "user", "content": "hi"}],
                "stream": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status().as_u16(), want, "model '{model}'");
        let body: serde_json::Value = res.json().await.unwrap();
        if want == 200 {
            assert_eq!(body["model"], model);
        } else {
            assert_eq!(body["error"]["code"], "model_not_found");
        }
    }
    drop(data);
}
