//! Handlers for `POST /v1/chat/completions` and `POST /chat/completions`.
//!
//! Enforces:
//! - Validation of model, messages, roles, and tool definitions.
//! - Alias resolution and model existence verification (`<model_name>`, `<model_name>/<agent>`).
//! - Per-request tool policy narrowing (`X-Gateway-Tool-Policy`): no wider than the profile's.
//! - Incremental streaming of text deltas and tool calls.
//! - Concurrent keepalives (: keepalive\n\n) every keepalive_interval.
//! - Cumulative text limit of 2 MiB and tool limits.
//! - Client disconnect drop guard calling `Adapter::cancel` and `Adapter::stop`.
//! - Non-streaming chat completion JSON response.

use std::sync::Arc;

use axum::{
    body::Body,
    extract::{Extension, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::adapters::AgentKind;
use crate::api::AppState;
use crate::api::auth::AuthenticatedProfile;
use crate::api::errors::OpenAiErrorResponse;
use crate::api::types::{ChatCompletionRequest, KNOWN_PART_TYPES};
use crate::conversations::{TurnCapture, TurnOutput, TurnRequest};
use crate::dashboard::live::RequestGuard;
use crate::keying;
use crate::passthrough::{self, Passthrough};
use crate::policy::{self, NarrowError};
use crate::traffic::capture::PendingCapture;
use crate::traffic::http::UpstreamCapture;

pub struct ValidatedChatRequest {
    pub model: String,
    pub prompt: String,
    pub system_prompt: Option<String>,
    pub stream: Option<bool>,
    pub include_usage: bool,
}

/// A message content part whose `type` the gateway does not know, as an error message.
fn unknown_content_part(json_val: &serde_json::Value) -> Option<String> {
    let messages = json_val.get("messages")?.as_array()?;
    for (i, msg) in messages.iter().enumerate() {
        let Some(parts) = msg.get("content").and_then(Value::as_array) else {
            continue;
        };
        for part in parts {
            if let Some(t) = part.get("type").and_then(Value::as_str)
                && !KNOWN_PART_TYPES.contains(&t)
            {
                return Some(format!(
                    "Message at index {i} has a content part of unsupported type '{t}'. Expected one of: {}",
                    KNOWN_PART_TYPES.join(", ")
                ));
            }
        }
    }
    None
}

fn validate_and_parse_request(
    raw_bytes: &[u8],
) -> Result<ValidatedChatRequest, (StatusCode, OpenAiErrorResponse)> {
    let json_val: serde_json::Value = match serde_json::from_slice(raw_bytes) {
        Ok(v) => v,
        Err(_) => {
            let (status, body) =
                OpenAiErrorResponse::bad_request_with_code("Invalid JSON body", "invalid_json");
            return Err((status, body.0));
        }
    };

    if !json_val.is_object() {
        let (status, body) = OpenAiErrorResponse::bad_request("Request body must be a JSON object");
        return Err((status, body.0));
    }

    if let Some(err) = unknown_content_part(&json_val) {
        let (status, body) = OpenAiErrorResponse::bad_request_with_code(err, "unsupported_content");
        return Err((status, body.0));
    }

    let req: ChatCompletionRequest = match serde_json::from_value(json_val) {
        Ok(r) => r,
        Err(e) => {
            let (status, body) = OpenAiErrorResponse::bad_request(e.to_string());
            return Err((status, body.0));
        }
    };

    let model = match req.model.as_deref().map(str::trim) {
        Some(m) if !m.is_empty() => m.to_string(),
        _ => {
            let (status, body) =
                OpenAiErrorResponse::bad_request("Field 'model' is required and must be a non-empty string");
            return Err((status, body.0));
        }
    };

    let msgs = req.messages.as_deref().unwrap_or(&[]);
    if msgs.is_empty() {
        let (status, body) =
            OpenAiErrorResponse::bad_request("Field 'messages' is required and must be a non-empty array");
        return Err((status, body.0));
    }

    for (i, msg) in msgs.iter().enumerate() {
        let role = msg.role.as_deref().unwrap_or("").trim();
        match role {
            "system" | "developer" | "user" | "assistant" => {}
            "tool" => {
                let id = msg.tool_call_id.as_deref().unwrap_or("").trim();
                if id.is_empty() {
                    let (status, body) = OpenAiErrorResponse::bad_request(format!(
                        "Message at index {i} with role 'tool' must have a non-empty 'tool_call_id'"
                    ));
                    return Err((status, body.0));
                }
            }
            _ => {
                let (status, body) = OpenAiErrorResponse::bad_request(format!(
                    "Message at index {i} has invalid role '{role}'. Expected one of: system, developer, user, assistant, tool"
                ));
                return Err((status, body.0));
            }
        }
    }

    if let Some(tools) = &req.tools {
        for (i, tool) in tools.iter().enumerate() {
            match &tool.function {
                Some(f) if !f.name.as_deref().unwrap_or("").trim().is_empty() => {}
                _ => {
                    let (status, body) = OpenAiErrorResponse::bad_request(format!(
                        "Tool at index {i} must have a function object with a valid non-empty 'name'"
                    ));
                    return Err((status, body.0));
                }
            }
        }
    }

    let prompt = msgs
        .iter()
        .rev()
        .find(|m| m.role.as_deref() == Some("user"))
        .and_then(|m| m.content.as_ref())
        .map(|c| c.to_plain_text())
        .unwrap_or_default();

    let system_prompt = msgs
        .iter()
        .find(|m| m.role.as_deref() == Some("system") || m.role.as_deref() == Some("developer"))
        .and_then(|m| m.content.as_ref())
        .map(|c| c.to_plain_text());

    let include_usage = req.stream_options.as_ref().is_some_and(|s| s.include_usage);

    Ok(ValidatedChatRequest {
        model,
        prompt,
        system_prompt,
        stream: req.stream,
        include_usage,
    })
}

/// Handler for chat completions (streaming and non-streaming).
pub async fn chat_completions(
    State(state): State<Arc<AppState>>,
    Extension(auth_profile): Extension<AuthenticatedProfile>,
    req: axum::extract::Request,
) -> Response {
    let (parts, body) = req.into_parts();
    let policy_header = match parts.headers.get(policy::POLICY_HEADER) {
        None => None,
        Some(v) => match v.to_str() {
            Ok(s) => Some(s.to_string()),
            Err(_) => Some(String::new()),
        },
    };
    // Counted until the reply's body ends or the client goes away (only with the dashboard on).
    let live = state.dashboard.as_ref().map(|d| d.live.begin(&auth_profile.name));
    let limit_bytes = state.config.server.body_limit_mb * 1024 * 1024;
    let raw_bytes = match axum::body::to_bytes(body, limit_bytes).await {
        Ok(b) => b,
        Err(_) => {
            let resp = OpenAiErrorResponse::payload_too_large_with_close("Payload too large");
            PendingCapture::record_payload_too_large(&state.traffic, &state.secrets, &auth_profile, &resp);
            return match live {
                Some(guard) => guard.track(resp).await,
                None => resp,
            };
        }
    };

    if let Some(guard) = &live {
        let (model, stream) = peek_model_and_stream(&raw_bytes);
        guard.describe(model, stream.unwrap_or(auth_profile.profile.stream_default));
    }

    let mut capture = PendingCapture::start(
        &state.traffic,
        &state.secrets,
        &auth_profile,
        &parts.headers,
        &raw_bytes,
    );
    // One slot for the agent that runs the turn, read by both the capture and the live view.
    if let (Some(capture), Some(guard)) = (capture.as_mut(), live.as_ref()) {
        capture.share_agent_slot(guard.agent_slot());
        guard.set_capture_id(capture.id().to_string());
    }
    let agent_slot = live
        .as_ref()
        .map(RequestGuard::agent_slot)
        .or_else(|| capture.as_ref().map(PendingCapture::agent_slot));
    let turn_capture = TurnCapture {
        agent_slot,
        traffic: state.traffic.clone(),
        secrets: state.secrets.clone(),
        parent_id: capture.as_ref().map(|c| c.id().to_string()),
        live_attempts: state.dashboard.as_ref().map(|d| d.live_attempts.clone()),
    };
    let response = dispatch_chat(
        &state,
        &auth_profile,
        &parts.headers,
        policy_header.as_deref(),
        &raw_bytes,
        turn_capture,
        live.as_ref(),
    )
    .await;

    // Inside the capture, so that it sees the reply as it was made.
    let response = match live {
        Some(guard) => guard.track(response).await,
        None => response,
    };

    match capture {
        Some(cap) => cap.wrap_response(response).await,
        None => response,
    }
}

async fn dispatch_chat(
    state: &AppState,
    auth_profile: &AuthenticatedProfile,
    headers: &HeaderMap,
    policy_header: Option<&str>,
    raw_bytes: &[u8],
    turn_capture: TurnCapture,
    live: Option<&RequestGuard>,
) -> Response {
    let upstream_capture = UpstreamCapture::new(
        turn_capture.traffic.clone(),
        turn_capture.secrets.clone(),
        turn_capture.parent_id.clone(),
        turn_capture.live_attempts.clone(),
    );

    if let Some(response) = try_chain(state, auth_profile, headers, raw_bytes, live, &upstream_capture).await
    {
        return response;
    }

    if let Some(response) =
        try_passthrough(state, auth_profile, headers, raw_bytes, live, &upstream_capture).await
    {
        return response;
    }

    if let Some(response) = try_subscription(state, auth_profile, raw_bytes, live, &upstream_capture).await {
        return response;
    }

    let chat_req = match validate_and_parse_request(raw_bytes) {
        Ok(r) => r,
        Err((status, err_body)) => return (status, axum::Json(err_body)).into_response(),
    };

    let raw_model = chat_req.model;
    let model_name = &state.config.gateway.model_name;
    let resolved_model = {
        let target = auth_profile.profile.aliases.get(&raw_model).unwrap_or(&raw_model);
        let points_to_sub = state.subscriptions.split(target).is_some()
            || state
                .config
                .chains
                .get(target)
                .is_some_and(|c| c.models.iter().any(|e| state.subscriptions.split(e).is_some()));
        if is_gateway_model_request(&raw_model, model_name) && points_to_sub {
            &raw_model
        } else {
            target
        }
    };
    let is_valid_model = resolved_model == model_name
        || auth_profile
            .profile
            .allowed_agents
            .iter()
            .any(|a| resolved_model == &format!("{model_name}/{a}"));

    if !is_valid_model {
        let (status, body) =
            OpenAiErrorResponse::not_found(format!("The model '{raw_model}' does not exist"));
        return (status, body).into_response();
    }

    let tool_policy = match policy::narrow(auth_profile.profile.tool_policy, policy_header) {
        Ok(p) => p,
        Err(e @ NarrowError::Wider { .. }) => {
            let (status, body) = OpenAiErrorResponse::policy_not_allowed(e.to_string());
            return (status, body).into_response();
        }
        Err(e @ NarrowError::Invalid) => {
            let (status, body) = OpenAiErrorResponse::bad_request(e.to_string());
            return (status, body).into_response();
        }
    };

    let agent_override = if resolved_model != model_name {
        resolved_model
            .strip_prefix(&format!("{model_name}/"))
            .and_then(|a| a.parse::<AgentKind>().ok())
    } else {
        None
    };

    let raw_json: Value = match serde_json::from_slice(raw_bytes) {
        Ok(v) => v,
        Err(_) => serde_json::json!({}),
    };

    let conv_key = match keying::conversation_key(
        &auth_profile.name,
        &auth_profile.profile.conversation_key,
        &raw_json,
        headers,
    ) {
        Ok(k) => k,
        Err(e) => {
            let (status, body) = OpenAiErrorResponse::bad_request(e.to_string());
            return (status, body).into_response();
        }
    };

    let raw_messages: Vec<Value> = raw_json
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let is_streaming = chat_req.stream.unwrap_or(auth_profile.profile.stream_default);

    let (cancel_tx, cancel_rx) = oneshot::channel();
    let turn_req = TurnRequest {
        key: conv_key,
        profile_name: auth_profile.name.clone(),
        profile: Arc::new(auth_profile.profile.clone()),
        policy: tool_policy,
        model: raw_model,
        agent_override,
        raw_request: raw_json,
        messages: raw_messages,
        stream: is_streaming,
        include_usage: chat_req.include_usage,
    };

    let submit_res = state
        .conversations
        .submit_turn_with_capture(turn_req, cancel_rx, turn_capture)
        .await;
    drop(cancel_tx);
    match submit_res {
        Ok(TurnOutput::Streaming(stream)) => {
            let mut response = Response::new(Body::from_stream(stream));
            *response.status_mut() = StatusCode::OK;
            set_sse_headers(response.headers_mut());
            response
        }
        Ok(TurnOutput::NonStreaming(resp)) => (StatusCode::OK, axum::Json(resp)).into_response(),
        Err((status, body)) => (status, body).into_response(),
    }
}

/// The request's `model` and `stream`, skipping everything else.
fn peek_model_and_stream(raw_bytes: &[u8]) -> (Option<String>, Option<bool>) {
    #[derive(serde::Deserialize)]
    struct Peek {
        #[serde(default)]
        model: Option<Value>,
        #[serde(default)]
        stream: Option<Value>,
    }
    let Ok(peek) = serde_json::from_slice::<Peek>(raw_bytes) else {
        return (None, None);
    };
    // A long name is replaced whole, not cut: half a secret would get past the redaction.
    let model = peek.model.as_ref().and_then(Value::as_str).map(|m| {
        if m.len() > 256 {
            "(model name too long)".to_string()
        } else {
            m.to_string()
        }
    });
    (model, peek.stream.as_ref().and_then(Value::as_bool))
}

fn is_gateway_model_request(raw_model: &str, model_name: &str) -> bool {
    raw_model == model_name
        || raw_model
            .strip_prefix(model_name)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Fallback chains (P5, #028 S3): dispatched outside `config.models.is_empty()` so chains
/// containing only `[subscriptions.*]` entries work without `[models.*]`.
async fn try_chain(
    state: &AppState,
    auth_profile: &AuthenticatedProfile,
    headers: &HeaderMap,
    raw_bytes: &[u8],
    live: Option<&RequestGuard>,
    capture: &UpstreamCapture,
) -> Option<Response> {
    if state.config.chains.is_empty() {
        return None;
    }
    let raw_model = passthrough::peek_model(raw_bytes)?;
    let raw_model = raw_model.trim();
    let resolved = auth_profile
        .profile
        .aliases
        .get(raw_model)
        .map(String::as_str)
        .unwrap_or(raw_model);
    let chain = state.config.chains.get(resolved)?;
    let has_subscription = chain
        .models
        .iter()
        .any(|entry| state.subscriptions.split(entry).is_some());
    if has_subscription && is_gateway_model_request(raw_model, &state.config.gateway.model_name) {
        return None;
    }
    if !auth_profile.profile.allows_model(resolved) {
        let (status, body) =
            OpenAiErrorResponse::not_found(format!("The model '{raw_model}' does not exist"));
        return Some((status, body).into_response());
    }
    let deadline = std::time::Duration::from_secs(auth_profile.profile.deadline_seconds);
    if let Some(guard) = live {
        guard.set_route(format!("chain/{resolved}"));
    }
    Some(
        state
            .passthrough
            .chain_with_profile_and_capture(
                resolved,
                chain,
                &state.config.models,
                &state.subscriptions,
                &auth_profile.name,
                Some(&auth_profile.profile),
                raw_bytes,
                headers,
                deadline,
                capture.clone(),
            )
            .await,
    )
}

/// The models passthrough (P5): when the request's model, after the profile's aliases, is
/// `<upstream>/<id>` for a configured upstream, the reply is the upstream's (or a 404 when the
/// profile does not allow it, the same as for an unknown model). `None`: not a passthrough model,
/// so the normal path runs unchanged.
async fn try_passthrough(
    state: &AppState,
    auth_profile: &AuthenticatedProfile,
    headers: &HeaderMap,
    raw_bytes: &[u8],
    live: Option<&RequestGuard>,
    capture: &UpstreamCapture,
) -> Option<Response> {
    if state.config.models.is_empty() {
        return None;
    }
    let raw_model = passthrough::peek_model(raw_bytes)?;
    let raw_model = raw_model.trim();
    let resolved = auth_profile
        .profile
        .aliases
        .get(raw_model)
        .map(String::as_str)
        .unwrap_or(raw_model);
    let deadline = std::time::Duration::from_secs(auth_profile.profile.deadline_seconds);
    let (name, upstream, model_id) = Passthrough::split(&state.config.models, resolved)?;
    if !auth_profile.profile.allows_model(resolved) {
        let (status, body) =
            OpenAiErrorResponse::not_found(format!("The model '{raw_model}' does not exist"));
        return Some((status, body).into_response());
    }
    if let Some(guard) = live {
        guard.set_route(format!("upstream/{name}"));
    }
    Some(
        state
            .passthrough
            .chat_with_capture(
                name,
                upstream,
                model_id,
                raw_bytes,
                headers,
                deadline,
                capture.clone(),
            )
            .await,
    )
}

/// Subscription models (#028): when the request's model, after profile aliases, is `<name>/<id>`
/// for a configured subscription, dispatch to that subscription (or return 404 when the profile
/// does not allow it, matching unknown models). `None`: not a subscription model.
async fn try_subscription(
    state: &AppState,
    auth_profile: &AuthenticatedProfile,
    raw_bytes: &[u8],
    live: Option<&RequestGuard>,
    capture: &UpstreamCapture,
) -> Option<Response> {
    if state.subscriptions.is_empty() {
        return None;
    }
    let raw_model = passthrough::peek_model(raw_bytes)?;
    let raw_model = raw_model.trim();
    if is_gateway_model_request(raw_model, &state.config.gateway.model_name) {
        return None;
    }
    let resolved = auth_profile
        .profile
        .aliases
        .get(raw_model)
        .map(String::as_str)
        .unwrap_or(raw_model);
    let (name, _provider, model_id) = state.subscriptions.split(resolved)?;
    if !auth_profile.profile.allows_subscription(resolved) {
        let (status, body) =
            OpenAiErrorResponse::not_found(format!("The model '{raw_model}' does not exist"));
        return Some((status, body).into_response());
    }
    let deadline = std::time::Duration::from_secs(auth_profile.profile.deadline_seconds);
    if let Some(guard) = live {
        guard.set_route(format!("subscription/{name}"));
    }
    Some(
        state
            .subscriptions
            .chat_with_profile_and_capture(
                name,
                model_id,
                &auth_profile.name,
                &auth_profile.profile,
                raw_bytes,
                deadline,
                capture.clone(),
            )
            .await,
    )
}

/// The headers of an SSE response; all are fixed values, so nothing here can fail.
fn set_sse_headers(headers: &mut HeaderMap) {
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
}
