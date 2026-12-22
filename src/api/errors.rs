//! OpenAI-compatible error responses.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;

/// Top-level OpenAI error envelope.
#[derive(Debug, Clone, Serialize)]
pub struct OpenAiErrorResponse {
    pub error: OpenAiError,
}

/// The inner error object matching the OpenAI wire specification.
#[derive(Debug, Clone, Serialize)]
pub struct OpenAiError {
    pub message: String,
    #[serde(rename = "type")]
    pub error_type: String,
    pub param: Option<String>,
    pub code: Option<String>,
}

impl OpenAiErrorResponse {
    pub fn new(
        message: impl Into<String>,
        error_type: impl Into<String>,
        param: Option<String>,
        code: Option<String>,
    ) -> Self {
        Self {
            error: OpenAiError {
                message: message.into(),
                error_type: error_type.into(),
                param,
                code,
            },
        }
    }

    pub fn unauthorized(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::UNAUTHORIZED,
            Json(Self::new(
                message,
                "invalid_request_error",
                None,
                Some("invalid_api_key".to_string()),
            )),
        )
    }

    pub fn not_found(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        Self::model_not_found(message)
    }

    pub fn model_not_found(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::NOT_FOUND,
            Json(Self::new(
                message,
                "invalid_request_error",
                Some("model".to_string()),
                Some("model_not_found".to_string()),
            )),
        )
    }

    pub fn route_not_found(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::NOT_FOUND,
            Json(Self::new(
                message,
                "invalid_request_error",
                None,
                Some("not_found".to_string()),
            )),
        )
    }

    pub fn bad_request(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::BAD_REQUEST,
            Json(Self::new(
                message,
                "invalid_request_error",
                None,
                Some("invalid_request_error".to_string()),
            )),
        )
    }

    pub fn bad_request_with_code(
        message: impl Into<String>,
        code: impl Into<String>,
    ) -> (StatusCode, Json<Self>) {
        (
            StatusCode::BAD_REQUEST,
            Json(Self::new(
                message,
                "invalid_request_error",
                None,
                Some(code.into()),
            )),
        )
    }

    /// A request asked for a tool policy wider than its profile's (`X-Gateway-Tool-Policy`).
    pub fn policy_not_allowed(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::FORBIDDEN,
            Json(Self::new(
                message,
                "permission_error",
                None,
                Some("policy_not_allowed".to_string()),
            )),
        )
    }

    pub fn internal_error(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(Self::new(
                message,
                "server_error",
                None,
                Some("agent_error".to_string()),
            )),
        )
    }

    pub fn payload_too_large(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(Self::new(
                message,
                "invalid_request_error",
                None,
                Some("payload_too_large".to_string()),
            )),
        )
    }

    pub fn payload_too_large_with_close(message: impl Into<String>) -> Response {
        let (status, body) = Self::payload_too_large(message);
        (status, [(axum::http::header::CONNECTION, "close")], body).into_response()
    }

    pub fn not_implemented(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::NOT_IMPLEMENTED,
            Json(Self::new(
                message,
                "api_error",
                None,
                Some("not_implemented".to_string()),
            )),
        )
    }

    /// All agent slots are busy and the wait timeout expired (503).
    pub fn no_agent_slot(message: impl Into<String>) -> (StatusCode, Json<Self>) {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(Self::new(
                message,
                "server_error",
                None,
                Some("no_agent_slot".to_string()),
            )),
        )
    }
}

impl IntoResponse for OpenAiErrorResponse {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, Json(self)).into_response()
    }
}
