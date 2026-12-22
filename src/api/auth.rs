//! Authentication layer: bearer token extraction and constant-time profile matching.
//!
//! Enforces:
//! - Bearer token is compared against EVERY profile in constant time before deciding.
//! - Missing or invalid token produces an OpenAI-compatible 401 response.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{
    extract::{Request, State},
    http::header::AUTHORIZATION,
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::api::errors::OpenAiErrorResponse;
use crate::config::ProfileConfig;

/// Authenticated profile attached to request extensions.
#[derive(Debug, Clone)]
pub struct AuthenticatedProfile {
    pub name: String,
    pub profile: ProfileConfig,
}

/// Errors that can occur during authentication.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AuthError {
    #[error("missing authorization header")]
    Missing,
    #[error("invalid authorization header format (expected Bearer <token>)")]
    InvalidFormat,
    #[error("invalid token")]
    InvalidToken,
}

/// Find a matching profile by candidate bearer token.
///
/// Compares the candidate token against EVERY profile in constant time to avoid
/// timing attacks leaking the number or positions of valid profiles.
pub fn find_profile_by_token<'a>(
    profiles: &'a BTreeMap<String, ProfileConfig>,
    candidate_token: &str,
) -> Option<(&'a str, &'a ProfileConfig)> {
    let mut matched: Option<(&'a str, &'a ProfileConfig)> = None;

    for (name, profile) in profiles {
        let is_match = profile.token.constant_time_eq(candidate_token);
        if is_match {
            matched = Some((name.as_str(), profile));
        }
    }

    matched
}

/// Authenticate a raw `Authorization` header value against the configured profiles.
pub fn authenticate<'a>(
    profiles: &'a BTreeMap<String, ProfileConfig>,
    auth_header: Option<&str>,
) -> Result<(&'a str, &'a ProfileConfig), AuthError> {
    let header = auth_header.ok_or(AuthError::Missing)?;
    let mut parts = header.split_whitespace();
    let scheme = parts.next().ok_or(AuthError::InvalidFormat)?;
    let token = parts.next().ok_or(AuthError::InvalidFormat)?;
    if parts.next().is_some() {
        return Err(AuthError::InvalidFormat);
    }
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(AuthError::InvalidFormat);
    }

    find_profile_by_token(profiles, token).ok_or(AuthError::InvalidToken)
}

/// Axum middleware checking Bearer authentication on incoming requests.
pub async fn auth_middleware(
    State(state): State<Arc<crate::api::AppState>>,
    mut req: Request,
    next: Next,
) -> Response {
    let auth_header = req.headers().get(AUTHORIZATION).and_then(|v| v.to_str().ok());

    match authenticate(&state.config.profiles, auth_header) {
        Ok((name, profile)) => {
            req.extensions_mut().insert(AuthenticatedProfile {
                name: name.to_string(),
                profile: profile.clone(),
            });
            next.run(req).await
        }
        Err(err) => {
            let msg = match err {
                AuthError::Missing => "Missing Authorization header. Expected 'Bearer <token>'.",
                AuthError::InvalidFormat => "Invalid Authorization header format. Expected 'Bearer <token>'.",
                AuthError::InvalidToken => "Invalid API key provided.",
            };
            let (status, body) = OpenAiErrorResponse::unauthorized(msg);
            (status, body).into_response()
        }
    }
}
