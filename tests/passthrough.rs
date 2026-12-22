//! P5 S2: the models passthrough and `GET /models`, against mock upstreams on `127.0.0.1:0`.
//! No test reaches the internet. Keys are made up (`sk-test-A`, ...), in temp files.

mod support;

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures::StreamExt;
use gateway::adapters::fake::FakeAdapter;
use gateway::config::Config;
use gateway::passthrough::PassthroughOptions;
use support::guard::ServerGuard;
use tokio::sync::Notify;

const TOKEN: &str = "test-token-0123456789abcdef0123456789";
const TOKEN2: &str = "second-token-0123456789abcdef012345678";
const CANARY: &str = "sk-canary-P5-SECRET-VALUE-424242";

// ---------------------------------------------------------------- mock upstream

#[derive(Clone, Debug)]
struct Rec {
    method: String,
    path: String,
    headers: HeaderMap,
    body: Bytes,
}

struct Mock {
    /// `http://127.0.0.1:<port>/v1`
    base: String,
    recs: Arc<Mutex<Vec<Rec>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Mock {
    fn recs(&self) -> Vec<Rec> {
        self.recs.lock().unwrap().clone()
    }
    fn chat_recs(&self) -> Vec<Rec> {
        self.recs()
            .into_iter()
            .filter(|r| r.path.ends_with("/chat/completions"))
            .collect()
    }
    fn models_calls(&self) -> usize {
        self.recs().iter().filter(|r| r.path.ends_with("/models")).count()
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn mock<F, Fut>(f: F) -> Mock
where
    F: Fn(Rec) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    let recs = Arc::new(Mutex::new(Vec::new()));
    let recs2 = recs.clone();
    let f = Arc::new(f);
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let recs = recs2.clone();
        let f = f.clone();
        async move {
            let (parts, body) = req.into_parts();
            let body = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
            let rec = Rec {
                method: parts.method.to_string(),
                path: parts.uri.path().to_string(),
                headers: parts.headers,
                body,
            };
            recs.lock().unwrap().push(rec.clone());
            f(rec).await
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Mock {
        base: format!("http://127.0.0.1:{port}/v1"),
        recs,
        task,
    }
}

fn json_resp(status: u16, body: &str) -> Response {
    let mut r = Response::new(Body::from(body.to_string()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    r
}

fn bearer(rec: &Rec) -> Option<String> {
    rec.headers
        .get("authorization")
        .map(|v| v.to_str().unwrap().to_string())
}

// ---------------------------------------------------------------- gateway under test

struct Gw {
    base: String,
    _guard: ServerGuard,
    _dir: tempfile::TempDir,
}

fn keys_file(dir: &std::path::Path) -> String {
    let f = dir.join("keys.env");
    std::fs::write(
        &f,
        "K0=sk-test-A\nK1=sk-test-B\nCANARY_KEY=sk-canary-P5-SECRET-VALUE-424242\n",
    )
    .unwrap();
    f.to_str().unwrap().replace('\\', "/")
}

/// `models_toml` is the `[models.*]` text with `{ENV}` standing for the keys file path;
/// `profile_extra` is added to profile `test` (token TOKEN).
async fn gateway(models_toml: &str, profile_extra: &str, ttl: Duration) -> Gw {
    gateway_two(models_toml, profile_extra, "", ttl).await
}

async fn gateway_two(models_toml: &str, profile_extra: &str, second: &str, ttl: Duration) -> Gw {
    gateway_opts(
        models_toml,
        profile_extra,
        second,
        PassthroughOptions {
            model_cache_ttl: ttl,
            ..PassthroughOptions::default()
        },
    )
    .await
}

async fn gateway_opts(
    models_toml: &str,
    profile_extra: &str,
    second: &str,
    options: PassthroughOptions,
) -> Gw {
    let dir = tempfile::tempdir().unwrap();
    let env = keys_file(dir.path());
    let models_toml = models_toml.replace("{ENV}", &env);
    let mut toml = format!(
        "{models_toml}\n[profiles.test]\ntoken = \"{TOKEN}\"\nallowed_agents = [\"fake\"]\nstream_default = false\ndeadline_seconds = 5\n{profile_extra}\n"
    );
    if !second.is_empty() {
        toml.push_str(&format!(
            "\n[profiles.other]\ntoken = \"{TOKEN2}\"\nallowed_agents = [\"fake\"]\ndeadline_seconds = 5\n{second}\n"
        ));
    }
    let config = Config::load_from_str(&toml).expect("test config");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let data = tempfile::tempdir().unwrap();
    let app = gateway::api::router_with_adapter_and_passthrough_options(
        config,
        Arc::new(FakeAdapter::default()),
        data.path().to_path_buf(),
        options,
    );
    tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });
    Gw {
        base: format!("http://127.0.0.1:{port}"),
        _guard: ServerGuard::new(shutdown_tx, data),
        _dir: dir,
    }
}

fn upstream_toml(name: &str, base: &str, keys: &[&str]) -> String {
    let keys: Vec<String> = keys.iter().map(|k| format!("\"dotenv:{{ENV}}#{k}\"")).collect();
    format!(
        "[models.{name}]\nbase_url = \"{base}\"\nkeys = [{}]\n",
        keys.join(", ")
    )
}

async fn post_raw(gw: &Gw, body: impl Into<reqwest::Body>) -> reqwest::Response {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .post(format!("{}/v1/chat/completions", gw.base))
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap()
}

async fn post_json(gw: &Gw, model: &str) -> reqwest::Response {
    post_raw(
        gw,
        format!(r#"{{"model":"{model}","messages":[{{"role":"user","content":"hi"}}]}}"#),
    )
    .await
}

async fn get_models(gw: &Gw, token: &str) -> Vec<(String, String)> {
    let v: serde_json::Value = reqwest::Client::new()
        .get(format!("{}/v1/models", gw.base))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    v["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["id"].as_str().unwrap().to_string(),
                m["owned_by"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

fn ids(models: &[(String, String)]) -> Vec<&str> {
    models.iter().map(|(i, _)| i.as_str()).collect()
}

async fn next_chunk(resp: &mut reqwest::Response) -> Option<Bytes> {
    tokio::time::timeout(Duration::from_secs(5), resp.chunk())
        .await
        .expect("chunk within 5 s")
        .expect("no body error")
}

// ---------------------------------------------------------------- proxy.test.ts cases

#[tokio::test]
async fn relays_status_headers_and_body_byte_for_byte() {
    // OpenRouter pads its body with leading \r\n and spaces; the gateway must not touch it.
    let padded = "\r\n   \r\n{\"id\":\"x\",\"choices\":[],\"n\":1.0}\n";
    let mock = mock(move |_| async move {
        let mut r = json_resp(200, padded);
        r.headers_mut()
            .insert("x-ratelimit-limit-req-minute", HeaderValue::from_static("2"));
        r.headers_mut()
            .append("set-cookie", HeaderValue::from_static("session=abc"));
        r
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let resp = post_json(&gw, "mistral/ministral-8b-latest").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["x-ratelimit-limit-req-minute"], "2");
    assert!(
        resp.headers().get("set-cookie").is_none(),
        "set-cookie is not relayed"
    );
    assert_eq!(resp.text().await.unwrap(), padded);
    assert_eq!(mock.chat_recs().len(), 1);
}

#[tokio::test]
async fn rotates_from_key_a_to_b_on_429_before_any_byte() {
    let mock = mock(|rec| async move {
        if bearer(&rec).as_deref() == Some("Bearer sk-test-A") {
            json_resp(429, r#"{"type":"rate_limited"}"#)
        } else {
            json_resp(200, r#"{"ok":true}"#)
        }
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0", "K1"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let resp = post_json(&gw, "mistral/m").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), r#"{"ok":true}"#);
    let seen: Vec<_> = mock.chat_recs().iter().map(|r| bearer(r).unwrap()).collect();
    assert_eq!(seen, ["Bearer sk-test-A", "Bearer sk-test-B"]);
}

fn models_body() -> &'static str {
    r#"{"object":"list","data":[{"id":"models/gemini-a"},{"id":"gemini-a"},{"id":"gemini-b"}]}"#
}

#[tokio::test]
async fn model_list_is_cached_for_the_ttl() {
    let mock = mock(|_| async { json_resp(200, models_body()) }).await;
    let toml = upstream_toml("gemini", &mock.base, &["K0"]);
    let gw = gateway(&toml, "models = [\"gemini/*\"]", Duration::from_secs(300)).await;
    get_models(&gw, TOKEN).await;
    get_models(&gw, TOKEN).await;
    assert_eq!(mock.models_calls(), 1, "second call is served from the cache");

    // injectable TTL: a short one expires
    let mock2 = mock_models_only().await;
    let gw2 = gateway(
        &upstream_toml("gemini", &mock2.base, &["K0"]),
        "models = [\"gemini/*\"]",
        Duration::from_millis(50),
    )
    .await;
    get_models(&gw2, TOKEN).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    get_models(&gw2, TOKEN).await;
    assert_eq!(mock2.models_calls(), 2);
}

async fn mock_models_only() -> Mock {
    mock(|_| async { json_resp(200, models_body()) }).await
}

#[tokio::test]
async fn model_list_falls_back_when_the_upstream_is_down() {
    // never reachable: /models still answers 200 with the gateway's own models
    let gw = gateway(
        &upstream_toml("gemini", "http://127.0.0.1:1/v1", &["K0"]),
        "models = [\"gemini/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let m = get_models(&gw, TOKEN).await;
    assert_eq!(ids(&m), ["orion", "orion/fake"]);

    // last good list is kept when a later fetch fails
    let fail = Arc::new(AtomicBool::new(false));
    let fail2 = fail.clone();
    let mock = mock(move |_| {
        let fail = fail2.clone();
        async move {
            if fail.load(Ordering::SeqCst) {
                json_resp(500, "{}")
            } else {
                json_resp(200, models_body())
            }
        }
    })
    .await;
    let gw = gateway(
        &upstream_toml("gemini", &mock.base, &["K0"]),
        "models = [\"gemini/*\"]",
        Duration::from_millis(30),
    )
    .await;
    assert_eq!(
        ids(&get_models(&gw, TOKEN).await),
        ["orion", "orion/fake", "gemini/gemini-a", "gemini/gemini-b"]
    );
    fail.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        ids(&get_models(&gw, TOKEN).await),
        ["orion", "orion/fake", "gemini/gemini-a", "gemini/gemini-b"]
    );
    assert!(mock.models_calls() >= 2);
}

#[tokio::test]
async fn a_mid_stream_upstream_error_ends_the_client_response_abruptly() {
    let mock = mock(|_| async {
        // the first chunk goes out (and with it the headers); the error comes later
        let stream = futures::stream::unfold(0u8, |step| async move {
            match step {
                0 => Some((
                    Ok::<Bytes, std::io::Error>(Bytes::from(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\n",
                    )),
                    1,
                )),
                1 => {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    Some((Err(std::io::Error::other("upstream broke")), 2))
                }
                _ => None,
            }
        });
        let mut r = Response::new(Body::from_stream(stream));
        r.headers_mut()
            .insert("content-type", HeaderValue::from_static("text/event-stream"));
        r
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let resp = post_raw(
        &gw,
        r#"{"model":"mistral/m","stream":true,"messages":[{"role":"user","content":"x"}]}"#,
    )
    .await;
    assert_eq!(resp.status(), 200);
    let mut stream = resp.bytes_stream();
    let mut text = String::new();
    let mut errored = false;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
    {
        match item {
            Ok(b) => text.push_str(&String::from_utf8_lossy(&b)),
            Err(_) => {
                errored = true;
                break;
            }
        }
    }
    assert!(
        errored,
        "the client's response must end with an error, not cleanly: {text}"
    );
    assert!(!text.contains("[DONE]"), "no fake [DONE]: {text}");
}

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_client_disconnect_aborts_the_upstream_request() {
    let dropped = Arc::new(AtomicBool::new(false));
    let dropped2 = dropped.clone();
    let mock = mock(move |_| {
        let flag = DropFlag(dropped2.clone());
        async move {
            let stream = futures::stream::unfold((flag, 0u8), |(flag, step)| async move {
                if step == 0 {
                    Some((
                        Ok::<Bytes, std::io::Error>(Bytes::from("data: {\"first\":1}\n\n")),
                        (flag, 1),
                    ))
                } else {
                    std::future::pending::<()>().await;
                    None
                }
            });
            let mut r = Response::new(Body::from_stream(stream));
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("text/event-stream"));
            r
        }
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let mut resp = post_raw(
        &gw,
        r#"{"model":"mistral/m","stream":true,"messages":[{"role":"user","content":"x"}]}"#,
    )
    .await;
    assert!(next_chunk(&mut resp).await.is_some());
    assert!(
        !dropped.load(Ordering::SeqCst),
        "the upstream is still being read"
    );
    drop(resp);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !dropped.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the mock never saw its connection drop"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------- forwarded request

#[tokio::test]
async fn forwards_the_client_bytes_with_only_model_changed() {
    let mock = mock(|_| async { json_resp(200, "{}") }).await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let cases = [
        (
            "{ \"z\" : 1e3,  \"temperature\":1.0 ,\"model\":\"mistral/ministral-8b-latest\", \"messages\":[{\"role\":\"user\",\"content\":\"caf\\u00e9 \\\"model\\\": 1\"}] , \"top_p\":0.10}",
            "{ \"z\" : 1e3,  \"temperature\":1.0 ,\"model\":\"ministral-8b-latest\", \"messages\":[{\"role\":\"user\",\"content\":\"caf\\u00e9 \\\"model\\\": 1\"}] , \"top_p\":0.10}",
        ),
        (
            "{\"messages\":[],\"nested\":{\"model\":\"keep\"},\n\t\"model\" :\n \"mistral/a\\/b\" }",
            "{\"messages\":[],\"nested\":{\"model\":\"keep\"},\n\t\"model\" :\n \"a/b\" }",
        ),
    ];
    for (sent, expected) in cases {
        let resp = post_raw(&gw, sent.to_string()).await;
        assert_eq!(resp.status(), 200, "{sent}");
        let recs = mock.chat_recs();
        assert_eq!(
            String::from_utf8(recs.last().unwrap().body.to_vec()).unwrap(),
            expected
        );
    }
}

/// An Antigravity tool call id: `<call id>~<thought signature>` (#041).
fn signed_id(call: &str) -> String {
    format!("{call}~{}", "Sig+/=".repeat(2_000))
}

/// The body of a tool turn with these two call ids, written as a client might (spacing, key order,
/// an `id` that is not a tool id).
fn tool_turn(model: &str, one: &str, two: &str) -> String {
    format!(
        "{{\"model\":\"{model}\", \"metadata\":{{\"id\":\"a~b\",\"tool_call_id\":\"c~d\"}},\"messages\" : [ {{\"role\":\"user\",\"content\":\"id~\"}}, {{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{{\"id\": \"{one}\" ,\"type\":\"function\",\"function\":{{\"name\":\"f\",\"arguments\":\"{{\\\"id\\\":\\\"e~f\\\"}}\"}}}},{{\"type\":\"function\",\"function\":{{\"name\":\"g\",\"arguments\":\"{{}}\"}},\"id\":\"{two}\"}}]}}, {{\"role\":\"tool\",\"content\":\"1\",\"tool_call_id\":\"{one}\"}},{{\"tool_call_id\" :\"{two}\",\"role\":\"tool\",\"content\":\"2\"}} ] }}"
    )
}

fn short(id: &str) -> String {
    let out = gateway::tool_ids::outbound_tool_id(id).into_owned();
    assert!(
        out.len() <= 40
            && out
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
        "{out}"
    );
    out
}

#[tokio::test]
async fn a_passthrough_gets_short_tool_ids_and_no_other_byte_changes() {
    let mock = mock(|_| async { json_resp(200, "{}") }).await;
    let gw = gateway(
        &upstream_toml("a", &mock.base, &["K0"]),
        "models = [\"a/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let (one, two) = (signed_id("call_1"), signed_id("call_2"));
    assert_ne!(short(&one), short(&two));
    let ordinary = tool_turn("a/m", "call_1", "toolu_01A09q90qw90lq917835lq9");
    for (sent, expected) in [
        (
            tool_turn("a/m", &one, &two),
            tool_turn("m", &short(&one), &short(&two)),
        ),
        (
            ordinary,
            tool_turn("m", "call_1", "toolu_01A09q90qw90lq917835lq9"),
        ),
    ] {
        assert_eq!(post_raw(&gw, sent).await.status(), 200);
        assert_eq!(body_of(mock.chat_recs().last().unwrap()), expected);
    }
}

#[tokio::test]
async fn sends_only_the_upstream_key_and_two_client_headers() {
    let mock = mock(|_| async { json_resp(200, "{}") }).await;
    let gw = gateway(
        &(upstream_toml("mistral", &mock.base, &["K0"]) + &upstream_toml("ollama-local", &mock.base, &[])),
        "models = [\"mistral/*\", \"ollama-local/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let send = |model: &str| {
        let body = format!(r#"{{"model":"{model}","messages":[]}}"#);
        reqwest::Client::new()
            .post(format!("{}/v1/chat/completions", gw.base))
            .header("Authorization", format!("Bearer {TOKEN}"))
            .header("Content-Type", "application/json")
            .header("Accept", "text/event-stream")
            .header("X-Custom-Client", "secret-client-header")
            .header("Cookie", "a=b")
            .header("X-Gateway-Tool-Policy", "none")
            .body(body)
            .send()
    };
    assert_eq!(send("mistral/m").await.unwrap().status(), 200);
    assert_eq!(send("ollama-local/m").await.unwrap().status(), 200);
    let recs = mock.chat_recs();
    assert_eq!(recs.len(), 2);
    for rec in &recs {
        assert_eq!(rec.method, "POST");
        assert_eq!(rec.headers["content-type"], "application/json");
        assert_eq!(rec.headers["accept"], "text/event-stream");
        for (name, value) in &rec.headers {
            let v = value.to_str().unwrap_or("");
            assert!(!v.contains(TOKEN), "gateway token leaked in header {name}");
            assert!(
                !v.contains("secret-client-header"),
                "client header leaked: {name}"
            );
        }
        for name in ["x-custom-client", "cookie", "x-gateway-tool-policy"] {
            assert!(rec.headers.get(name).is_none(), "{name} must not be forwarded");
        }
    }
    assert_eq!(bearer(&recs[0]).as_deref(), Some("Bearer sk-test-A"));
    assert_eq!(bearer(&recs[1]), None, "no Authorization with zero keys");
}

// ---------------------------------------------------------------- rotation counts

async fn status_mock_calls(status: u16, keys: &[&str]) -> (u16, usize) {
    let mock = mock(move |_| async move { json_resp(status, r#"{"e":1}"#) }).await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, keys),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let resp = post_json(&gw, "mistral/m").await;
    (resp.status().as_u16(), mock.chat_recs().len())
}

#[tokio::test]
async fn rotation_counts() {
    assert_eq!(
        status_mock_calls(429, &["K0"]).await,
        (429, 1),
        "one key: relayed after one call"
    );
    assert_eq!(
        status_mock_calls(401, &["K0", "K1"]).await,
        (401, 2),
        "two keys: second 401 relayed"
    );
    assert_eq!(status_mock_calls(403, &["K0", "K1"]).await, (403, 2));
    for never in [400u16, 422, 404, 500] {
        assert_eq!(
            status_mock_calls(never, &["K0", "K1"]).await,
            (never, 1),
            "{never} never rotates"
        );
    }
}

// ---------------------------------------------------------------- error relay and streaming

#[tokio::test]
async fn upstream_error_bodies_come_back_unchanged() {
    let array = r#"[{"error":{"code":400,"message":"API key not valid","status":"INVALID_ARGUMENT"}}]"#;
    let unprocessable = r#"{"object":"error","message":{"detail":[{"type":"extra_forbidden"}]},"type":"invalid_request_error","code":null}"#;
    let mock = mock(move |rec| async move {
        if String::from_utf8_lossy(&rec.body).contains("\"bad_field\"") {
            json_resp(422, unprocessable)
        } else {
            json_resp(400, array)
        }
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let r = post_raw(&gw, r#"{"model":"mistral/m","bad_field":1,"messages":[]}"#).await;
    assert_eq!(r.status(), 422);
    assert_eq!(r.text().await.unwrap(), unprocessable);
    let r = post_json(&gw, "mistral/m").await;
    assert_eq!(r.status(), 400);
    assert_eq!(r.text().await.unwrap(), array);
}

#[tokio::test]
async fn sse_goes_through_chunk_by_chunk() {
    let release = Arc::new(Notify::new());
    let release2 = release.clone();
    let mock = mock(move |_| {
        let release = release2.clone();
        async move {
            let stream = futures::stream::unfold((release, 0u8), |(release, step)| async move {
                match step {
                    0 => Some((
                        Ok::<Bytes, std::io::Error>(Bytes::from("data: {\"n\":1}\n\n")),
                        (release, 1),
                    )),
                    1 => {
                        release.notified().await;
                        Some((Ok(Bytes::from("data: [DONE]\n\n")), (release, 2)))
                    }
                    _ => None,
                }
            });
            let mut r = Response::new(Body::from_stream(stream));
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("text/event-stream"));
            r
        }
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let mut resp = post_raw(
        &gw,
        r#"{"model":"mistral/m","stream":true,"messages":[{"role":"user","content":"x"}]}"#,
    )
    .await;
    // the first chunk arrives while the mock is still holding back the last one
    let first = next_chunk(&mut resp).await.expect("first chunk");
    assert_eq!(&first[..], b"data: {\"n\":1}\n\n");
    release.notify_one();
    let mut rest = Vec::new();
    while let Some(c) = next_chunk(&mut resp).await {
        rest.extend_from_slice(&c);
    }
    assert_eq!(&rest[..], b"data: [DONE]\n\n");
}

// ---------------------------------------------------------------- allowlist, aliases, orion

#[tokio::test]
async fn allowlist_wildcard_exact_and_denied() {
    let mock = mock(|_| async { json_resp(200, r#"{"ok":1}"#) }).await;
    let toml = upstream_toml("mistral", &mock.base, &["K0"]) + &upstream_toml("gemini", &mock.base, &["K0"]);
    let gw = gateway(
        &toml,
        "models = [\"mistral/*\", \"gemini/only-this\"]",
        Duration::from_secs(300),
    )
    .await;
    assert_eq!(post_json(&gw, "mistral/anything").await.status(), 200);
    assert_eq!(post_json(&gw, "gemini/only-this").await.status(), 200);
    let denied = post_json(&gw, "gemini/other").await;
    assert_eq!(denied.status(), 404);
    let denied: serde_json::Value = denied.json().await.unwrap();
    let unknown = post_json(&gw, "nonesuch/other").await;
    assert_eq!(unknown.status(), 404);
    let unknown: serde_json::Value = unknown.json().await.unwrap();
    // identical shape: only the model name in the message differs
    assert_eq!(denied["error"]["code"], "model_not_found");
    assert_eq!(denied["error"]["code"], unknown["error"]["code"]);
    assert_eq!(denied["error"]["type"], unknown["error"]["type"]);
    assert_eq!(denied["error"]["param"], unknown["error"]["param"]);
    assert_eq!(
        denied["error"]["message"],
        "The model 'gemini/other' does not exist"
    );
    assert_eq!(
        unknown["error"]["message"],
        "The model 'nonesuch/other' does not exist"
    );
    assert_eq!(
        mock.chat_recs().len(),
        2,
        "denied requests never reach the upstream"
    );
}

#[tokio::test]
async fn a_profile_without_models_gets_404_and_no_upstream_ids() {
    let mock = mock(|_| async { json_resp(200, models_body()) }).await;
    let gw = gateway(
        &upstream_toml("gemini", &mock.base, &["K0"]),
        "",
        Duration::from_secs(300),
    )
    .await;
    assert_eq!(post_json(&gw, "gemini/gemini-a").await.status(), 404);
    assert_eq!(ids(&get_models(&gw, TOKEN).await), ["orion", "orion/fake"]);
    assert_eq!(
        mock.models_calls(),
        0,
        "no upstream call for a profile that allows none"
    );
    assert!(mock.chat_recs().is_empty());
}

#[tokio::test]
async fn an_alias_can_resolve_to_a_passthrough_model() {
    let mock = mock(|_| async { json_resp(200, r#"{"ok":1}"#) }).await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]\n[profiles.test.aliases]\nfast = \"mistral/small-latest\"\n",
        Duration::from_secs(300),
    )
    .await;
    let r = post_json(&gw, "fast").await;
    assert_eq!(r.status(), 200);
    let body = String::from_utf8(mock.chat_recs()[0].body.to_vec()).unwrap();
    assert!(body.contains(r#""model":"small-latest""#), "{body}");
}

#[tokio::test]
async fn orion_and_other_models_keep_todays_paths() {
    let mock = mock(|_| async { json_resp(200, "{}") }).await;
    let gw = gateway(
        &upstream_toml("mistral", &mock.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let r = post_json(&gw, "orion").await;
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "echo: hi");
    assert_eq!(post_json(&gw, "orion/nonesuch").await.status(), 404);
    // not an object, or no string model: today's errors
    assert_eq!(post_raw(&gw, "[1]").await.status(), 400);
    assert_eq!(post_raw(&gw, r#"{"model":5,"messages":[]}"#).await.status(), 400);
    // `mistral/` with an empty id is not a passthrough
    assert_eq!(post_json(&gw, "mistral/").await.status(), 404);
    assert!(mock.chat_recs().is_empty());
}

// ---------------------------------------------------------------- GET /models

#[tokio::test]
async fn models_are_stripped_prefixed_filtered_and_deduplicated() {
    let mock = mock(|_| async { json_resp(200, models_body()) }).await;
    let toml = upstream_toml("gemini", &mock.base, &["K0"]);
    let gw = gateway(&toml, "models = [\"gemini/*\"]", Duration::from_secs(300)).await;
    let m = get_models(&gw, TOKEN).await;
    assert_eq!(
        ids(&m),
        ["orion", "orion/fake", "gemini/gemini-a", "gemini/gemini-b"]
    );
    assert_eq!(m[2].1, "gemini", "owned_by is the upstream");
    assert_eq!(m[0].1, "gateway");
    let rec = mock
        .recs()
        .into_iter()
        .find(|r| r.path.ends_with("/models"))
        .unwrap();
    assert_eq!(rec.method, "GET");
    assert_eq!(rec.path, "/v1/models");
    assert_eq!(bearer(&rec).as_deref(), Some("Bearer sk-test-A"));

    let mock = mock_models_only().await;
    let gw = gateway(
        &upstream_toml("gemini", &mock.base, &["K0"]),
        "models = [\"gemini/gemini-b\"]",
        Duration::from_secs(300),
    )
    .await;
    assert_eq!(
        ids(&get_models(&gw, TOKEN).await),
        ["orion", "orion/fake", "gemini/gemini-b"]
    );
}

#[tokio::test]
async fn a_fixed_models_list_never_calls_the_upstream() {
    let mock = mock(|_| async { json_resp(200, models_body()) }).await;
    let toml = format!(
        "{}models = [\"fixed-1\", \"fixed-2\", \"fixed-1\"]\n",
        upstream_toml("gemini", &mock.base, &["K0"])
    );
    let gw = gateway(&toml, "models = [\"gemini/*\"]", Duration::from_secs(300)).await;
    let m = get_models(&gw, TOKEN).await;
    assert_eq!(
        ids(&m),
        ["orion", "orion/fake", "gemini/fixed-1", "gemini/fixed-2"]
    );
    assert_eq!(mock.models_calls(), 0);
}

#[tokio::test]
async fn two_profiles_share_one_fetch_inside_the_ttl() {
    let mock = mock(|_| async { json_resp(200, models_body()) }).await;
    let gw = gateway_two(
        &upstream_toml("gemini", &mock.base, &["K0"]),
        "models = [\"gemini/*\"]",
        "models = [\"gemini/gemini-a\"]",
        Duration::from_secs(300),
    )
    .await;
    let a = get_models(&gw, TOKEN).await;
    let b = get_models(&gw, TOKEN2).await;
    assert_eq!(
        ids(&a),
        ["orion", "orion/fake", "gemini/gemini-a", "gemini/gemini-b"]
    );
    assert_eq!(ids(&b), ["orion", "orion/fake", "gemini/gemini-a"]);
    assert_eq!(mock.models_calls(), 1);
}

// ---------------------------------------------------------------- failures and secrets

struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl LogCapture {
    fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let b2 = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || {
                struct W(Arc<Mutex<Vec<u8>>>);
                impl std::io::Write for W {
                    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                        self.0.lock().unwrap().extend_from_slice(b);
                        Ok(b.len())
                    }
                    fn flush(&mut self) -> std::io::Result<()> {
                        Ok(())
                    }
                }
                W(b2.clone())
            })
            .finish();
        (Self(buf), tracing::subscriber::set_default(subscriber))
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).to_string()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn failures_are_502_and_leak_neither_keys_nor_urls() {
    let (logs, _guard) = LogCapture::install();
    let toml = format!(
        "{}{}{}",
        // unreachable upstream, with a real (made-up) key
        "[models.down]\nbase_url = \"http://127.0.0.1:1/v1?token=URLSECRET\"\nkeys = [\"dotenv:{ENV}#CANARY_KEY\"]\n",
        // a key that cannot be resolved (NAME absent), in a file that holds the canary
        "[models.nokey]\nbase_url = \"http://127.0.0.1:1/v1\"\nkeys = [\"dotenv:{ENV}#ABSENT_NAME\"]\n",
        ""
    );
    let gw = gateway(
        &toml,
        "models = [\"down/*\", \"nokey/*\"]",
        Duration::from_secs(300),
    )
    .await;

    let r = post_json(&gw, "down/m").await;
    assert_eq!(r.status(), 502);
    let body = r.text().await.unwrap();
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"]["code"], "upstream_unavailable");
    assert!(body.contains("'down'"), "names the upstream: {body}");

    let r = post_json(&gw, "nokey/m").await;
    assert_eq!(r.status(), 502);
    let body2 = r.text().await.unwrap();
    let v: serde_json::Value = serde_json::from_str(&body2).unwrap();
    assert_eq!(v["error"]["code"], "upstream_key_error");
    assert!(body2.contains("'nokey'"), "{body2}");

    // /models with the same broken upstreams still answers 200
    let m = get_models(&gw, TOKEN).await;
    assert_eq!(ids(&m), ["orion", "orion/fake"]);

    let all = logs.text();
    for text in [&body, &body2, &all] {
        assert!(!text.contains(CANARY), "the key leaked: {text}");
        assert!(!text.contains("URLSECRET"), "the URL query leaked: {text}");
        assert!(!text.contains("sk-test-"), "a key leaked: {text}");
        assert!(!text.contains(TOKEN), "the gateway token leaked: {text}");
    }
    assert!(
        all.contains("down") || all.contains("nokey"),
        "expected warn/debug lines: {all}"
    );
}

// ================================================================ S3: the fallback chain

fn fixed(
    status: u16,
    body: &'static str,
) -> impl Fn(Rec) -> std::future::Ready<Response> + Send + Sync + 'static {
    move |_| std::future::ready(json_resp(status, body))
}

fn chain_toml(entries: &[&str]) -> String {
    let list: Vec<String> = entries.iter().map(|e| format!("\"{e}\"")).collect();
    format!("[chains.free]\nmodels = [{}]\n", list.join(", "))
}

const CHAIN_PROFILE: &str = "models = [\"free\", \"a/*\", \"b/*\"]";

fn two_upstreams(a: &Mock, b: &Mock, keys_a: &[&str]) -> String {
    upstream_toml("a", &a.base, keys_a) + &upstream_toml("b", &b.base, &["K0"])
}

async fn chain_gw(ups: &str, entries: &[&str], extra: &str) -> Gw {
    gateway(
        &(ups.to_string() + &chain_toml(entries)),
        &format!("{CHAIN_PROFILE}\n{extra}"),
        Duration::from_secs(300),
    )
    .await
}

fn up_header(resp: &reqwest::Response) -> String {
    resp.headers()["x-gateway-upstream"].to_str().unwrap().to_string()
}

fn body_of(rec: &Rec) -> String {
    String::from_utf8(rec.body.to_vec()).unwrap()
}

#[tokio::test]
async fn chain_first_entry_answers_and_the_header_names_it() {
    let a = mock(fixed(200, r#"{"from":"a"}"#)).await;
    let b = mock(fixed(200, r#"{"from":"b"}"#)).await;
    let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/model-a", "b/model-b"], "").await;
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 200);
    assert_eq!(up_header(&r), "a/model-a");
    assert_eq!(r.text().await.unwrap(), r#"{"from":"a"}"#);
    assert_eq!(a.chat_recs().len(), 1);
    assert_eq!(b.chat_recs().len(), 0);
    assert!(body_of(&a.chat_recs()[0]).contains(r#""model":"model-a""#));
}

#[tokio::test]
async fn a_plain_passthrough_response_names_its_upstream_too() {
    let a = mock(fixed(200, "{}")).await;
    let gw = gateway(
        &upstream_toml("a", &a.base, &["K0"]),
        "models = [\"a/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let r = post_json(&gw, "a/some/model").await;
    assert_eq!(up_header(&r), "a/some/model");
    // an error reply carries it too, and orion replies do not
    let down = gateway(
        &upstream_toml("a", "http://127.0.0.1:1/v1", &["K0"]),
        "models = [\"a/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let r = post_json(&down, "a/x").await;
    assert_eq!(r.status(), 502);
    assert_eq!(up_header(&r), "a/x");
    assert!(
        post_json(&gw, "orion")
            .await
            .headers()
            .get("x-gateway-upstream")
            .is_none()
    );
}

#[tokio::test]
async fn chain_moves_on_after_429_and_each_entry_gets_its_own_model() {
    let a = mock(fixed(429, r#"{"limit":1}"#)).await;
    let b = mock(fixed(200, r#"{"from":"b"}"#)).await;
    let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/model-a", "b/model-b"], "").await;
    let r = post_raw(&gw, r#"{ "model" : "free", "x": 1.0, "messages":[] }"#).await;
    assert_eq!(r.status(), 200);
    assert_eq!(up_header(&r), "b/model-b");
    assert_eq!(a.chat_recs().len(), 1);
    assert_eq!(
        body_of(&a.chat_recs()[0]),
        r#"{ "model" : "model-a", "x": 1.0, "messages":[] }"#
    );
    assert_eq!(
        body_of(&b.chat_recs()[0]),
        r#"{ "model" : "model-b", "x": 1.0, "messages":[] }"#
    );
}

#[tokio::test]
async fn every_chain_step_gets_the_same_short_tool_ids() {
    let a = mock(fixed(429, r#"{"limit":1}"#)).await;
    let b = mock(fixed(200, r#"{"from":"b"}"#)).await;
    let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/model-a", "b/model-b"], "").await;
    let (one, two) = (signed_id("call_1"), signed_id("call_2"));
    let r = post_raw(&gw, tool_turn("free", &one, &two)).await;
    assert_eq!(r.status(), 200);
    for (mock, model) in [(&a, "model-a"), (&b, "model-b")] {
        assert_eq!(
            body_of(&mock.chat_recs()[0]),
            tool_turn(model, &short(&one), &short(&two))
        );
    }
}

#[tokio::test]
async fn chain_falls_back_on_402_503_404_and_an_unreachable_entry() {
    for status in [402u16, 503, 404, 401, 403, 408, 500] {
        let a = mock(fixed(status, r#"{"e":1}"#)).await;
        let b = mock(fixed(200, "{}")).await;
        let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/m", "b/m"], "").await;
        let r = post_json(&gw, "free").await;
        assert_eq!(r.status(), 200, "{status} must fall back");
        assert_eq!(up_header(&r), "b/m");
    }
    // unreachable first entry
    let b = mock(fixed(200, "{}")).await;
    let ups = upstream_toml("a", "http://127.0.0.1:1/v1", &["K0"]) + &upstream_toml("b", &b.base, &["K0"]);
    let gw = chain_gw(&ups, &["a/m", "b/m"], "").await;
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 200);
    assert_eq!(up_header(&r), "b/m");
    // an unresolvable key on the first entry
    let ups = upstream_toml("a", &b.base, &["NOT_THERE"]) + &upstream_toml("b", &b.base, &["K0"]);
    let gw = chain_gw(&ups, &["a/m", "b/m"], "").await;
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 200);
    assert_eq!(up_header(&r), "b/m");
}

#[tokio::test]
async fn chain_relays_400_413_and_422_without_calling_the_next_entry() {
    for status in [400u16, 413, 422, 418] {
        let a = mock(fixed(status, r#"{"bad":"request"}"#)).await;
        let b = mock(fixed(200, "{}")).await;
        let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/m", "b/m"], "").await;
        let r = post_json(&gw, "free").await;
        assert_eq!(r.status().as_u16(), status);
        assert_eq!(up_header(&r), "a/m");
        assert_eq!(r.text().await.unwrap(), r#"{"bad":"request"}"#);
        assert_eq!(
            b.chat_recs().len(),
            0,
            "{status}: the second entry must not be called"
        );
    }
}

#[tokio::test]
async fn chain_with_every_entry_failing_relays_the_last_one() {
    let a = mock(fixed(429, r#"{"who":"a"}"#)).await;
    let b = mock(fixed(503, r#"{"who":"b"}"#)).await;
    let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/m", "b/m"], "").await;
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 503);
    assert_eq!(up_header(&r), "b/m");
    assert_eq!(r.text().await.unwrap(), r#"{"who":"b"}"#);

    // all unreachable: the last entry's 502
    let ups = upstream_toml("a", "http://127.0.0.1:1/v1", &["K0"])
        + &upstream_toml("b", "http://127.0.0.1:1/v1", &["K0"]);
    let gw = chain_gw(&ups, &["a/m", "b/m"], "").await;
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 502);
    assert_eq!(up_header(&r), "b/m");
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["error"]["code"], "upstream_unavailable");
}

fn manual_clock() -> (gateway::passthrough::Clock, Arc<Mutex<std::time::Instant>>) {
    let now = Arc::new(Mutex::new(std::time::Instant::now()));
    let n2 = now.clone();
    (Arc::new(move || *n2.lock().unwrap()), now)
}

#[tokio::test]
async fn chain_cooldown_skips_an_entry_then_retries_it_after_the_ttl() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let a_limited = Arc::new(AtomicBool::new(true));
    let (o1, l1) = (order.clone(), a_limited.clone());
    let a = mock(move |_| {
        let (o, l) = (o1.clone(), l1.clone());
        async move {
            o.lock().unwrap().push("a");
            if l.load(Ordering::SeqCst) {
                json_resp(429, "{}")
            } else {
                json_resp(200, r#"{"from":"a"}"#)
            }
        }
    })
    .await;
    let o2 = order.clone();
    let b = mock(move |_| {
        let o = o2.clone();
        async move {
            o.lock().unwrap().push("b");
            json_resp(200, r#"{"from":"b"}"#)
        }
    })
    .await;
    let (clock, now) = manual_clock();
    let toml = two_upstreams(&a, &b, &["K0"]) + &chain_toml(&["a/m", "b/m"]) + "cooldown_seconds = 60\n";
    let gw = gateway_opts(
        &toml,
        CHAIN_PROFILE,
        "",
        PassthroughOptions {
            clock,
            ..PassthroughOptions::default()
        },
    )
    .await;

    assert_eq!(up_header(&post_json(&gw, "free").await), "b/m"); // a: 429, then b
    assert_eq!(up_header(&post_json(&gw, "free").await), "b/m"); // a is cooling: skipped
    assert_eq!(*order.lock().unwrap(), ["a", "b", "b"]);

    *now.lock().unwrap() += Duration::from_secs(61);
    a_limited.store(false, Ordering::SeqCst);
    assert_eq!(up_header(&post_json(&gw, "free").await), "a/m"); // tried again after the TTL
    assert_eq!(*order.lock().unwrap(), ["a", "b", "b", "a"]);
}

#[tokio::test]
async fn chain_with_every_entry_cooling_tries_them_in_order_anyway() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (o1, o2) = (order.clone(), order.clone());
    let a = mock(move |_| {
        let o = o1.clone();
        async move {
            o.lock().unwrap().push("a");
            json_resp(429, r#"{"who":"a"}"#)
        }
    })
    .await;
    let b = mock(move |_| {
        let o = o2.clone();
        async move {
            o.lock().unwrap().push("b");
            json_resp(402, r#"{"who":"b"}"#)
        }
    })
    .await;
    let (clock, _now) = manual_clock();
    let gw = gateway_opts(
        &(two_upstreams(&a, &b, &["K0"]) + &chain_toml(&["a/m", "b/m"])),
        CHAIN_PROFILE,
        "",
        PassthroughOptions {
            clock,
            ..PassthroughOptions::default()
        },
    )
    .await;
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 402); // both fail; the last one's reply
    assert_eq!(*order.lock().unwrap(), ["a", "b"]);
    // both are cooling now: still tried, in order
    let r = post_json(&gw, "free").await;
    assert_eq!(r.status(), 402);
    assert_eq!(r.text().await.unwrap(), r#"{"who":"b"}"#);
    assert_eq!(*order.lock().unwrap(), ["a", "b", "a", "b"]);
}

#[tokio::test]
async fn chain_entry_rotates_its_keys_before_the_chain_moves_on() {
    let a = mock(|rec| async move {
        if bearer(&rec).as_deref() == Some("Bearer sk-test-A") {
            json_resp(429, "{}")
        } else {
            json_resp(200, r#"{"from":"a"}"#)
        }
    })
    .await;
    let b = mock(fixed(200, r#"{"from":"b"}"#)).await;
    let gw = chain_gw(&two_upstreams(&a, &b, &["K0", "K1"]), &["a/m", "b/m"], "").await;
    let r = post_json(&gw, "free").await;
    assert_eq!(up_header(&r), "a/m");
    assert_eq!(a.chat_recs().len(), 2, "key A, then key B");
    assert_eq!(b.chat_recs().len(), 0);
}

#[tokio::test]
async fn chain_never_falls_back_after_a_byte_was_relayed() {
    let a = mock(|_| async {
        let stream = futures::stream::unfold(0u8, |step| async move {
            match step {
                0 => Some((Ok::<Bytes, std::io::Error>(Bytes::from("data: {\"n\":1}\n\n")), 1)),
                1 => {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    Some((Err(std::io::Error::other("upstream broke")), 2))
                }
                _ => None,
            }
        });
        let mut r = Response::new(Body::from_stream(stream));
        r.headers_mut()
            .insert("content-type", HeaderValue::from_static("text/event-stream"));
        r
    })
    .await;
    let b = mock(fixed(200, r#"{"from":"b"}"#)).await;
    let gw = chain_gw(&two_upstreams(&a, &b, &["K0"]), &["a/m", "b/m"], "").await;
    let resp = post_raw(&gw, r#"{"model":"free","stream":true,"messages":[]}"#).await;
    assert_eq!(resp.status(), 200);
    assert_eq!(up_header(&resp), "a/m");
    let mut stream = resp.bytes_stream();
    let mut text = String::new();
    let mut errored = false;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
    {
        match item {
            Ok(c) => text.push_str(&String::from_utf8_lossy(&c)),
            Err(_) => {
                errored = true;
                break;
            }
        }
    }
    assert!(errored && !text.contains("[DONE]"), "abrupt end expected: {text}");
    assert_eq!(b.chat_recs().len(), 0, "no fallback after the first byte");
}

#[tokio::test]
async fn chain_allowlist_alias_and_models_listing() {
    let a = mock(fixed(200, r#"{"from":"a"}"#)).await;
    let b = mock(fixed(200, r#"{"from":"b"}"#)).await;
    let toml = two_upstreams(&a, &b, &["K0"]) + &chain_toml(&["a/m", "b/m"]);
    // profile `test` reaches the chain (and has an alias to it); profile `other` does not
    let gw = gateway_two(
        &toml,
        &format!("{CHAIN_PROFILE}\n[profiles.test.aliases]\nauto = \"free\"\n"),
        "models = [\"a/*\"]",
        Duration::from_secs(300),
    )
    .await;
    assert_eq!(up_header(&post_json(&gw, "free").await), "a/m");
    assert_eq!(
        up_header(&post_json(&gw, "auto").await),
        "a/m",
        "an alias to a chain"
    );

    // /models lists the chain as `free`, owned by the gateway, only for the allowing profile
    let mine = get_models(&gw, TOKEN).await;
    assert!(
        mine.contains(&("free".to_string(), "gateway".to_string())),
        "{mine:?}"
    );
    let theirs = get_models(&gw, TOKEN2).await;
    assert!(!ids(&theirs).contains(&"free"), "{theirs:?}");

    // the refused chain is the same 404 as an unknown model
    let other = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", gw.base))
        .header("Authorization", format!("Bearer {TOKEN2}"))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"free","messages":[{"role":"user","content":"x"}]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), 404);
    let v: serde_json::Value = other.json().await.unwrap();
    assert_eq!(v["error"]["code"], "model_not_found");
    assert_eq!(v["error"]["message"], "The model 'free' does not exist");
    assert_eq!(
        a.chat_recs().len(),
        2,
        "only the allowed profile's two requests reached it"
    );
}

// ================================================================ fix round (review of 43e0342)

#[tokio::test]
async fn s1_a_hanging_models_upstream_does_not_stack_up_waits() {
    let mock = mock(|_| async {
        std::future::pending::<()>().await;
        json_resp(200, "{}")
    })
    .await;
    let (clock, now) = manual_clock();
    let gw = gateway_opts(
        &upstream_toml("gemini", &mock.base, &["K0"]),
        "models = [\"gemini/*\"]",
        "",
        PassthroughOptions {
            clock,
            ..PassthroughOptions::default()
        },
    )
    .await;
    // three concurrent calls share one in-flight fetch: all return after ~5 s, not 5/10/15 s
    let started = std::time::Instant::now();
    let (a, b, c) = tokio::join!(
        get_models(&gw, TOKEN),
        get_models(&gw, TOKEN),
        get_models(&gw, TOKEN)
    );
    let took = started.elapsed();
    for m in [&a, &b, &c] {
        assert_eq!(ids(m), ["orion", "orion/fake"]);
    }
    assert!(took < Duration::from_secs(7), "concurrent /models took {took:?}");
    assert_eq!(mock.models_calls(), 1, "one shared fetch");

    // a fourth call inside 30 s returns at once, without a fetch
    let started = std::time::Instant::now();
    get_models(&gw, TOKEN).await;
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(mock.models_calls(), 1);

    // after the 30 s the upstream is asked again
    *now.lock().unwrap() += Duration::from_secs(31);
    get_models(&gw, TOKEN).await;
    assert_eq!(mock.models_calls(), 2);
}

#[tokio::test]
async fn s2_the_retry_takes_the_next_key_not_the_global_counter() {
    let a = mock(|rec| async move {
        if bearer(&rec).as_deref() == Some("Bearer sk-test-A") {
            tokio::time::sleep(Duration::from_millis(300)).await;
            json_resp(429, "{}")
        } else {
            json_resp(200, "{}")
        }
    })
    .await;
    let gw = gateway(
        &upstream_toml("mistral", &a.base, &["K0", "K1"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let rs = futures::future::join_all((0..4).map(|_| post_json(&gw, "mistral/m"))).await;
    let statuses: Vec<u16> = rs.iter().map(|r| r.status().as_u16()).collect();
    assert_eq!(statuses, [200, 200, 200, 200]);
    let key_a = a
        .chat_recs()
        .iter()
        .filter(|r| bearer(r).as_deref() == Some("Bearer sk-test-A"))
        .count();
    assert_eq!(
        key_a, 2,
        "the two requests that failed on A retry with B, never A again"
    );
}

#[tokio::test]
async fn s3_a_redirect_is_relayed_and_never_followed() {
    let target = mock(fixed(200, r#"{"followed":true}"#)).await;
    let location = format!("{}/chat/completions", target.base);
    let loc = location.clone();
    let redirecting = mock(move |_| {
        let loc = loc.clone();
        async move {
            let mut r = json_resp(307, r#"{"moved":1}"#);
            r.headers_mut()
                .insert("location", HeaderValue::from_str(&loc).unwrap());
            r
        }
    })
    .await;
    let other = mock(fixed(200, "{}")).await;
    let gw = gateway(
        &(upstream_toml("a", &redirecting.base, &["K0"])
            + &upstream_toml("b", &other.base, &["K0"])
            + &chain_toml(&["a/m", "b/m"])),
        "models = [\"a/*\", \"b/*\", \"free\"]",
        Duration::from_secs(300),
    )
    .await;
    for model in ["a/m", "free"] {
        let r = post_json(&gw, model).await;
        assert_eq!(r.status(), 307, "{model}");
        assert_eq!(r.headers()["location"].to_str().unwrap(), location);
        assert_eq!(r.text().await.unwrap(), r#"{"moved":1}"#);
    }
    assert_eq!(target.chat_recs().len(), 0, "the Location target is never called");
    assert_eq!(other.chat_recs().len(), 0, "a 3xx in a chain is relay-and-stop");
}

#[tokio::test]
async fn n1_a_duplicate_model_key_falls_to_todays_path_and_reaches_no_upstream() {
    let a = mock(fixed(200, "{}")).await;
    let gw = gateway(
        &upstream_toml("mistral", &a.base, &["K0"]),
        "models = [\"mistral/*\"]",
        Duration::from_secs(300),
    )
    .await;
    let r = post_raw(
        &gw,
        r#"{"model":"orion","model":"mistral/m","messages":[{"role":"user","content":"x"}]}"#,
    )
    .await;
    // today's path reads the last `model` ("mistral/m", which is no agent) and refuses it
    assert_eq!(r.status(), 404);
    assert_eq!(a.chat_recs().len(), 0, "nothing reaches the upstream");
}
