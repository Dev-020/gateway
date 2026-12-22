//! P5 live tests: the passthrough against the real Mistral, Gemini and OpenRouter APIs.
//!
//! All `#[ignore]`: the Orchestrator runs them by hand, with `GATEWAY_LIVE_DOTENV` set to a dotenv
//! file that holds `MISTRAL_0`, `GEMINI_0` and `OPENROUTER_0`. A provider whose key name is missing
//! is skipped. No key is ever printed. Mistral's free tier allows two requests a minute, so its
//! calls are paced 32 s apart.
//!
//! Run: `GATEWAY_LIVE_DOTENV=<path> cargo test --test passthrough_live -- --ignored --test-threads=1`

use std::sync::Arc;
use std::time::Duration;

use gateway::adapters::fake::FakeAdapter;
use gateway::config::Config;

const TOKEN: &str = "live-token-0123456789abcdef0123456789ab";
const MISTRAL_PACE: Duration = Duration::from_secs(32);

struct Provider {
    name: &'static str,
    base_url: &'static str,
    key_name: &'static str,
    model: &'static str,
    /// A model id `/models` must list, as `<name>/<id>`.
    listed: &'static str,
}

const PROVIDERS: [Provider; 3] = [
    Provider {
        name: "mistral",
        base_url: "https://api.mistral.ai/v1",
        key_name: "MISTRAL_0",
        model: "ministral-8b-latest",
        listed: "ministral-8b-latest",
    },
    Provider {
        name: "gemini",
        base_url: "https://generativelanguage.googleapis.com/v1beta/openai",
        key_name: "GEMINI_0",
        model: "gemini-3.1-flash-lite",
        listed: "gemini-3.1-flash-lite",
    },
    Provider {
        name: "openrouter",
        base_url: "https://openrouter.ai/api/v1",
        key_name: "OPENROUTER_0",
        model: "openrouter/free",
        listed: "openrouter/free",
    },
];

/// The dotenv path from the environment, or `None` (the test then skips).
fn dotenv_path() -> Option<String> {
    let p = std::env::var("GATEWAY_LIVE_DOTENV").ok()?;
    Some(p.replace('\\', "/"))
}

/// Whether the file defines `name`. Looks at line starts only; never keeps or prints a value.
fn has_key(path: &str, name: &str) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    text.lines().any(|l| {
        let l = l.trim();
        let l = l.strip_prefix("export ").unwrap_or(l).trim_start();
        l.strip_prefix(name)
            .is_some_and(|r| r.trim_start().starts_with('='))
    })
}

struct Live {
    base: String,
    _data: tempfile::TempDir,
}

async fn start(p: &Provider, dotenv: &str) -> Live {
    let toml = format!(
        "[models.{n}]\nbase_url = \"{u}\"\nkeys = [\"dotenv:{dotenv}#{k}\"]\n\n[profiles.live]\ntoken = \"{TOKEN}\"\nallowed_agents = [\"fake\"]\ndeadline_seconds = 120\nmodels = [\"{n}/*\"]\n",
        n = p.name,
        u = p.base_url,
        k = p.key_name,
    );
    let config = Config::load_from_str(&toml).expect("live config");
    let data = tempfile::tempdir().expect("data dir");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let app = gateway::api::router_with_adapter_and_data_dir(
        config,
        Arc::new(FakeAdapter::default()),
        data.path().to_path_buf(),
    );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Live {
        base: format!("http://127.0.0.1:{port}"),
        _data: data,
    }
}

async fn chat(live: &Live, p: &Provider, stream: bool) -> (u16, String) {
    let body = serde_json::json!({
        "model": format!("{}/{}", p.name, p.model),
        "messages": [{"role": "user", "content": "Reply with the single word PONG."}],
        "max_tokens": 64,
        "stream": stream,
    });
    let resp = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", live.base))
        .header("Authorization", format!("Bearer {TOKEN}"))
        .timeout(Duration::from_secs(150))
        .json(&body)
        .send()
        .await
        .expect("gateway reachable");
    let status = resp.status().as_u16();
    (status, resp.text().await.expect("body"))
}

async fn run(p: &Provider) {
    let Some(dotenv) = dotenv_path() else {
        eprintln!("GATEWAY_LIVE_DOTENV is not set: skipping {}", p.name);
        return;
    };
    if !has_key(&dotenv, p.key_name) {
        eprintln!("{} is not in the dotenv file: skipping {}", p.key_name, p.name);
        return;
    }
    let live = start(p, &dotenv).await;
    let pace = p.name == "mistral";

    // /models lists a known id
    let models: serde_json::Value = reqwest::Client::new()
        .get(format!("{}/v1/models", live.base))
        .header("Authorization", format!("Bearer {TOKEN}"))
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .expect("models")
        .json()
        .await
        .expect("models json");
    let want = format!("{}/{}", p.name, p.listed);
    let listed: Vec<&str> = models["data"]
        .as_array()
        .expect("data")
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(listed.contains(&want.as_str()), "/models lacks {want}");
    if pace {
        tokio::time::sleep(MISTRAL_PACE).await;
    }

    // one plain request
    let (status, body) = chat(&live, p, false).await;
    assert_eq!(status, 200, "{} plain request failed: status {status}", p.name);
    let v: serde_json::Value = serde_json::from_str(body.trim()).expect("plain reply is JSON");
    assert!(v["choices"].is_array(), "{}: no choices in the reply", p.name);
    if pace {
        tokio::time::sleep(MISTRAL_PACE).await;
    }

    // one streamed request
    let (status, body) = chat(&live, p, true).await;
    assert_eq!(status, 200, "{} streamed request failed: status {status}", p.name);
    assert!(body.contains("data:"), "{}: no SSE data lines", p.name);
    assert!(
        body.contains("[DONE]"),
        "{}: the stream did not end with [DONE]",
        p.name
    );
}

#[tokio::test]
#[ignore = "live: needs GATEWAY_LIVE_DOTENV and the internet"]
async fn live_mistral() {
    run(&PROVIDERS[0]).await;
}

#[tokio::test]
#[ignore = "live: needs GATEWAY_LIVE_DOTENV and the internet"]
async fn live_gemini() {
    run(&PROVIDERS[1]).await;
}

#[tokio::test]
#[ignore = "live: needs GATEWAY_LIVE_DOTENV and the internet"]
async fn live_openrouter() {
    run(&PROVIDERS[2]).await;
}

/// One request through a chain, OpenRouter first and Mistral behind it. It passes whichever entry
/// answers (OpenRouter's free tier may be out of requests), and checks `x-gateway-upstream`.
#[tokio::test]
#[ignore = "live: needs GATEWAY_LIVE_DOTENV and the internet"]
async fn live_chain_openrouter_then_mistral() {
    let Some(dotenv) = dotenv_path() else {
        eprintln!("GATEWAY_LIVE_DOTENV is not set: skipping the chain test");
        return;
    };
    let (or, mi) = (&PROVIDERS[2], &PROVIDERS[0]);
    if !has_key(&dotenv, or.key_name) || !has_key(&dotenv, mi.key_name) {
        eprintln!("a key name is missing from the dotenv file: skipping the chain test");
        return;
    }
    let toml = format!(
        "[models.openrouter]\nbase_url = \"{}\"\nkeys = [\"dotenv:{dotenv}#{}\"]\n\n[models.mistral]\nbase_url = \"{}\"\nkeys = [\"dotenv:{dotenv}#{}\"]\n\n[chains.free]\nmodels = [\"openrouter/{}\", \"mistral/{}\"]\n\n[profiles.live]\ntoken = \"{TOKEN}\"\nallowed_agents = [\"fake\"]\ndeadline_seconds = 120\nmodels = [\"free\", \"openrouter/*\", \"mistral/*\"]\n",
        or.base_url, or.key_name, mi.base_url, mi.key_name, or.model, mi.model,
    );
    let config = Config::load_from_str(&toml).expect("live chain config");
    let data = tempfile::tempdir().expect("data dir");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let app = gateway::api::router_with_adapter_and_data_dir(
        config,
        Arc::new(FakeAdapter::default()),
        data.path().to_path_buf(),
    );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let resp = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TOKEN}"))
        .timeout(Duration::from_secs(150))
        .json(&serde_json::json!({
            "model": "free",
            "messages": [{"role": "user", "content": "Reply with the single word PONG."}],
            "max_tokens": 64,
        }))
        .send()
        .await
        .expect("gateway reachable");
    let status = resp.status().as_u16();
    let upstream = resp
        .headers()
        .get("x-gateway-upstream")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    assert!(
        upstream.starts_with("openrouter/") || upstream.starts_with("mistral/"),
        "x-gateway-upstream names an entry of the chain, got {upstream:?}"
    );
    assert_eq!(status, 200, "the chain request failed (answered by {upstream})");
    eprintln!("the chain was answered by {upstream}");
}
