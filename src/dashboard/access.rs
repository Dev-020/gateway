//! Who may call a dashboard route. In this order: a loopback `Host` (against DNS rebinding), the
//! route's method (`GET` via [`guard`] and [`page_guard`], `POST` via [`refresh_guard`]), then the
//! dashboard token as `Authorization: Bearer` (and, on refresh, a single matching `Origin` if one
//! is sent). A refusal is a bare status with an empty body; every answer is `Cache-Control:
//! no-store` and `X-Content-Type-Options: nosniff`, and no answer has a CORS header.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::api::AppState;
use crate::secret::Secret;

/// `127.0.0.1`, `localhost` or `[::1]`, with the gateway's port or none.
pub fn is_loopback_host(host: &str, port: u16) -> bool {
    is_allowed_host(host, port, None)
}

/// Whether `host` is a standard loopback name (`127.0.0.1`, `localhost`, `[::1]`) or the
/// gateway's configured loopback `bind` address, with the gateway's port or none.
pub fn is_allowed_host(host: &str, port: u16, bind: Option<&str>) -> bool {
    let name = match host.rsplit_once(':') {
        // The colon inside `[::1]` is not a port separator.
        Some((name, p)) if !p.ends_with(']') => {
            if p != port.to_string() {
                return false;
            }
            name
        }
        _ => host,
    };
    if name == "127.0.0.1" || name == "[::1]" || name.eq_ignore_ascii_case("localhost") {
        return true;
    }
    bind.is_some_and(|b| matches_loopback_bind(name, b))
}

fn matches_loopback_bind(name: &str, bind: &str) -> bool {
    if !crate::config::is_loopback(bind) {
        return false;
    }
    let bind_trimmed = bind.trim_start_matches('[').trim_end_matches(']');
    if let Ok(bind_ip) = bind_trimmed.parse::<std::net::IpAddr>() {
        if !bind_ip.is_loopback() {
            return false;
        }
        return match bind_ip {
            std::net::IpAddr::V4(v4) => name.parse::<std::net::Ipv4Addr>().ok() == Some(v4),
            std::net::IpAddr::V6(v6) => {
                name.strip_prefix('[')
                    .and_then(|s| s.strip_suffix(']'))
                    .and_then(|s| s.parse::<std::net::Ipv6Addr>().ok())
                    == Some(v6)
            }
        };
    }
    name.eq_ignore_ascii_case(bind_trimmed)
}

/// Whether the request carries the dashboard token. The comparison is constant time.
fn has_token(headers: &HeaderMap, token: &Secret) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    let Ok(value) = value.to_str() else {
        return false;
    };
    let mut parts = value.split_whitespace();
    match (parts.next(), parts.next(), parts.next()) {
        (Some(scheme), Some(candidate), None) => {
            scheme.eq_ignore_ascii_case("bearer") && token.constant_time_eq(candidate)
        }
        _ => false,
    }
}

fn check_host(req: &Request, port: u16, bind: &str) -> Result<(), StatusCode> {
    let mut hosts = req.headers().get_all(header::HOST).iter();
    let (Some(host), None) = (hosts.next(), hosts.next()) else {
        return Err(StatusCode::FORBIDDEN);
    };
    if !host.to_str().is_ok_and(|h| is_allowed_host(h, port, Some(bind))) {
        return Err(StatusCode::FORBIDDEN);
    }
    // An absolute-form request line names a host of its own.
    if let Some(authority) = req.uri().authority()
        && !is_allowed_host(authority.as_str(), port, Some(bind))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
}

fn check_host_and_method(req: &Request, port: u16, bind: &str) -> Result<(), StatusCode> {
    check_host(req, port, bind)?;
    if req.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    Ok(())
}

/// If `Origin` is present, require exactly one value equal to `http://<Host>` (ASCII
/// case-insensitive). `null` and any other origin are refused with 403.
fn check_origin(headers: &HeaderMap) -> Result<(), StatusCode> {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let origin = match (origins.next(), origins.next()) {
        (None, None) => return Ok(()),
        (Some(o), None) => o,
        _ => return Err(StatusCode::FORBIDDEN),
    };
    let Ok(origin) = origin.to_str() else {
        return Err(StatusCode::FORBIDDEN);
    };
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return Err(StatusCode::FORBIDDEN);
    };
    let expected = format!("http://{host}");
    if origin.eq_ignore_ascii_case(&expected) {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

fn check(req: &Request, token: &Secret, port: u16, bind: &str) -> Result<(), StatusCode> {
    check_host_and_method(req, port, bind)?;
    if !has_token(req.headers(), token) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(())
}

fn check_refresh(req: &Request, token: &Secret, port: u16, bind: &str) -> Result<(), StatusCode> {
    check_host(req, port, bind)?;
    if req.method() != Method::POST {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if !has_token(req.headers(), token) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    check_origin(req.headers())
}

fn insert_common_headers(headers: &mut HeaderMap) {
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
}

/// The layer on every read-only dashboard API route.
pub async fn guard(State(state): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    // The routes are only added when the dashboard is on.
    let Some(dashboard) = state.dashboard.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = match check(&req, &dashboard.token, dashboard.port, &dashboard.bind) {
        Ok(()) => next.run(req).await,
        Err(status) => status.into_response(),
    };
    insert_common_headers(response.headers_mut());
    response
}

/// The layer on `POST /dashboard/api/usage/refresh`.
pub async fn refresh_guard(State(state): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    let Some(dashboard) = state.dashboard.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = match check_refresh(&req, &dashboard.token, dashboard.port, &dashboard.bind) {
        Ok(()) => next.run(req).await,
        Err(status) => status.into_response(),
    };
    insert_common_headers(response.headers_mut());
    response
}

/// The layer on `GET /dashboard`: checks loopback `Host` and `GET` without requiring a token,
/// and sets strict no-store, no-framing, and hash-pinned CSP headers.
pub async fn page_guard(State(state): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    let Some(dashboard) = state.dashboard.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = match check_host_and_method(&req, dashboard.port, &dashboard.bind) {
        Ok(()) => next.run(req).await,
        Err(status) => status.into_response(),
    };
    let headers = response.headers_mut();
    insert_common_headers(headers);
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        super::page::content_security_policy(),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_loopback_names_with_the_right_port_or_none() {
        for ok in [
            "127.0.0.1",
            "127.0.0.1:8790",
            "localhost",
            "LocalHost:8790",
            "[::1]",
            "[::1]:8790",
        ] {
            assert!(is_loopback_host(ok, 8790), "{ok}");
        }
        for bad in [
            "",
            "evil.example",
            "evil.example:8790",
            "127.0.0.1.evil.example",
            "localhost.",
            "127.0.0.1:8791",
            "127.0.0.1:",
            "127.0.0.1:08790",
            "localhost:8790:8790",
            "user@127.0.0.1",
            "0.0.0.0",
            "::1",
            "[::2]",
            "[::1]:1",
            "127.0.0.2",
        ] {
            assert!(!is_loopback_host(bad, 8790), "{bad}");
        }
    }

    #[test]
    fn configured_loopback_bind_is_accepted_but_non_loopback_is_never_accepted() {
        assert!(is_allowed_host("127.0.0.2", 8790, Some("127.0.0.2")));
        assert!(is_allowed_host("127.0.0.2:8790", 8790, Some("127.0.0.2")));
        assert!(is_allowed_host("127.0.0.1:8790", 8790, Some("127.0.0.2")));
        assert!(!is_allowed_host("127.0.0.3:8790", 8790, Some("127.0.0.2")));
        assert!(!is_allowed_host("127.0.0.2:8791", 8790, Some("127.0.0.2")));
        assert!(!is_allowed_host("0.0.0.0:8790", 8790, Some("0.0.0.0")));
        assert!(!is_allowed_host("192.168.1.5:8790", 8790, Some("192.168.1.5")));
    }
}
