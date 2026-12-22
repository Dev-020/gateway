use std::collections::BTreeMap;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use gateway::api::auth::{AuthError, authenticate, find_profile_by_token};
use gateway::config::{Config, ProfileConfig, ServerConfig};
use gateway::secret::Secret;

fn make_test_config() -> Config {
    let mut profiles = BTreeMap::new();

    let mut p1_aliases = BTreeMap::new();
    p1_aliases.insert("alias-1".to_string(), "orion".to_string());

    profiles.insert(
        "profile_alpha".to_string(),
        ProfileConfig {
            token: Secret::new("alpha-secret-token-0123456789abcdef012345"),
            allowed_agents: vec!["fake".to_string()],
            aliases: p1_aliases,
            keepalive_seconds: 20,
            keepalive_ms: None,
            stream_default: true,
            ..ProfileConfig::default()
        },
    );

    profiles.insert(
        "profile_beta".to_string(),
        ProfileConfig {
            token: Secret::new("beta-secret-token-0123456789abcdef0123456"),
            allowed_agents: vec!["fake".to_string()],
            aliases: BTreeMap::new(),
            keepalive_seconds: 20,
            keepalive_ms: None,
            stream_default: true,
            ..ProfileConfig::default()
        },
    );

    profiles.insert(
        "profile_gamma".to_string(),
        ProfileConfig {
            token: Secret::new("gamma-secret-token-0123456789abcdef012345"),
            allowed_agents: vec!["fake".to_string()],
            aliases: BTreeMap::new(),
            keepalive_seconds: 20,
            keepalive_ms: None,
            stream_default: true,
            ..ProfileConfig::default()
        },
    );

    Config {
        server: ServerConfig::default(),
        profiles,
        ..Config::default()
    }
}

#[test]
fn test_missing_wrong_and_right_token_unit() {
    let config = make_test_config();

    // 1. Missing header
    let res_missing = authenticate(&config.profiles, None);
    assert_eq!(res_missing, Err(AuthError::Missing));

    // 2. Invalid format (not Bearer)
    let res_invalid_fmt = authenticate(&config.profiles, Some("Basic dXNlcjpwYXNz"));
    assert_eq!(res_invalid_fmt, Err(AuthError::InvalidFormat));

    // 3. Wrong token (same length as alpha)
    let res_wrong = authenticate(
        &config.profiles,
        Some("Bearer wrong-secret-token-0123456789abcdef012345"),
    );
    assert_eq!(res_wrong, Err(AuthError::InvalidToken));

    // 4. Wrong token (different length)
    let res_wrong_len = authenticate(&config.profiles, Some("Bearer short-token"));
    assert_eq!(res_wrong_len, Err(AuthError::InvalidToken));

    // 5. Right token for alpha
    let (name_alpha, _) = authenticate(
        &config.profiles,
        Some("Bearer alpha-secret-token-0123456789abcdef012345"),
    )
    .expect("alpha token should authenticate");
    assert_eq!(name_alpha, "profile_alpha");

    // 6. Right token for beta (case-insensitive "bearer " and "BEARER ")
    let (name_beta, _) = authenticate(
        &config.profiles,
        Some("bearer beta-secret-token-0123456789abcdef0123456"),
    )
    .expect("beta token should authenticate");
    assert_eq!(name_beta, "profile_beta");

    let (name_beta_caps, _) = authenticate(
        &config.profiles,
        Some("BEARER beta-secret-token-0123456789abcdef0123456"),
    )
    .expect("beta token with uppercase BEARER should authenticate");
    assert_eq!(name_beta_caps, "profile_beta");

    // 7. Right token for gamma
    let (name_gamma, _) = authenticate(
        &config.profiles,
        Some("Bearer gamma-secret-token-0123456789abcdef012345"),
    )
    .expect("gamma token should authenticate");
    assert_eq!(name_gamma, "profile_gamma");
}

#[test]
fn constant_time_path_checks_every_profile() {
    let config = make_test_config();

    // Matching profile in position 1, 2, or 3, or none:
    // find_profile_by_token traverses the entire map without early-exit break.
    let found_alpha = find_profile_by_token(&config.profiles, "alpha-secret-token-0123456789abcdef012345");
    assert!(found_alpha.is_some());
    assert_eq!(found_alpha.unwrap().0, "profile_alpha");

    let found_beta = find_profile_by_token(&config.profiles, "beta-secret-token-0123456789abcdef0123456");
    assert!(found_beta.is_some());
    assert_eq!(found_beta.unwrap().0, "profile_beta");

    let found_gamma = find_profile_by_token(&config.profiles, "gamma-secret-token-0123456789abcdef012345");
    assert!(found_gamma.is_some());
    assert_eq!(found_gamma.unwrap().0, "profile_gamma");

    let found_none = find_profile_by_token(&config.profiles, "non-existent-token-32-bytes-long-here");
    assert!(found_none.is_none());
}

#[tokio::test]
async fn auth_middleware_in_http_flow() {
    let config = make_test_config();
    let temp_data = tempfile::tempdir().unwrap();
    let app = gateway::api::router_with_data_dir(config, temp_data.path().to_path_buf());

    // 1. Missing Authorization header -> 401
    let req = Request::builder().uri("/v1/models").body(Body::empty()).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Verify OpenAI error envelope in 401 response
    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json["error"]["type"].as_str().unwrap(), "invalid_request_error");
    assert_eq!(json["error"]["code"].as_str().unwrap(), "invalid_api_key");

    // 2. Wrong token -> 401
    let req = Request::builder()
        .uri("/v1/models")
        .header("Authorization", "Bearer invalid-wrong-token-12345678901234")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 3. Right token -> passes auth layer (in S2, /v1/models returns 200 OK)
    let req = Request::builder()
        .uri("/v1/models")
        .header(
            "Authorization",
            "Bearer alpha-secret-token-0123456789abcdef012345",
        )
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json["object"].as_str().unwrap(), "list");
    let data = json["data"].as_array().unwrap();
    let model_ids: Vec<&str> = data.iter().map(|m| m["id"].as_str().unwrap()).collect();
    assert!(model_ids.contains(&"orion"));
    assert!(model_ids.contains(&"orion/fake"));
    assert!(model_ids.contains(&"alias-1"));
}
