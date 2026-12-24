//! `GET /dashboard`: single-file HTML/CSS/JS monitoring UI compiled into the binary.
//!
//! No framework and no external resources. Every dynamic value goes into the DOM as text, never
//! as HTML, and the response carries a strict hash-pinned Content-Security-Policy.

use std::sync::LazyLock;

use axum::http::HeaderValue;
use axum::response::{Html, IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};

const RAW_HTML: &str = include_str!("dashboard.html");

/// HTML normalized to `\n` line endings so the served bytes match what browsers hash for CSP.
static HTML: LazyLock<String> = LazyLock::new(|| RAW_HTML.replace("\r\n", "\n"));

fn block_sha256_source(html: &str, open: &str, close: &str) -> String {
    let start = html
        .find(open)
        .map(|i| i + open.len())
        .expect("dashboard.html missing opening tag");
    let rest = &html[start..];
    let end = rest.find(close).expect("dashboard.html missing closing tag");
    assert!(
        !rest[end + close.len()..].contains(open),
        "dashboard.html must contain only one {open} block"
    );
    let digest = Sha256::digest(&rest.as_bytes()[..end]);
    format!("'sha256-{}'", STANDARD.encode(digest))
}

static CSP: LazyLock<HeaderValue> = LazyLock::new(|| {
    let style = block_sha256_source(&HTML, "<style>", "</style>");
    let script = block_sha256_source(&HTML, "<script>", "</script>");
    let policy = format!(
        "default-src 'none'; style-src {style}; script-src {script}; connect-src 'self'; \
         img-src 'none'; font-src 'none'; object-src 'none'; base-uri 'none'; \
         form-action 'none'; frame-ancestors 'none'"
    );
    HeaderValue::from_str(&policy).expect("valid Content-Security-Policy header")
});

/// Strict Content-Security-Policy pinning the inline style and script by SHA-256 hash.
pub fn content_security_policy() -> HeaderValue {
    CSP.clone()
}

/// Serve the dashboard HTML page.
pub async fn index() -> Response {
    Html(HTML.as_str()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csp_is_strict_and_pins_style_and_script_hashes() {
        let csp = content_security_policy().to_str().unwrap().to_string();
        assert!(csp.contains("default-src 'none'"), "{csp}");
        assert!(csp.contains("connect-src 'self'"), "{csp}");
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        assert!(csp.contains("script-src 'sha256-"), "{csp}");
        assert!(csp.contains("style-src 'sha256-"), "{csp}");
        assert!(!csp.contains("unsafe-inline"), "{csp}");
        assert!(!csp.contains("unsafe-eval"), "{csp}");
    }

    #[test]
    fn html_has_no_dom_sinks_inline_attrs_or_external_urls() {
        let html = HTML.as_str();
        for forbidden in [
            "innerHTML",
            "outerHTML",
            "insertAdjacentHTML",
            "document.write",
            "eval(",
            "new Function",
            "http://",
            "https://",
        ] {
            assert!(
                !html.contains(forbidden),
                "forbidden token {forbidden:?} in dashboard.html"
            );
        }
        // Only the style/script tags themselves, no inline `style="` HTML attributes.
        assert!(
            !html.contains(" style=\""),
            "inline style attribute in dashboard.html"
        );
        assert!(html.contains("open with gateway dashboard"));
        assert!(html.contains("history.replaceState"));
        assert!(html.contains("sessionStorage"));
        assert!(html.contains("renderFormattedDetail"));
        assert!(html.contains("!msg || typeof msg !== 'object'"));
        assert!(html.contains("Failed to open request"));
        assert!(html.contains("<h2>Cooldowns</h2>"));
        assert!(html.contains("No cooldowns active."));
        assert!(html.contains("<div>Entry</div><div>Reason</div><div>State</div><div>Time left</div>"));
        assert!(html.contains("trial in flight"));
        assert!(html.contains("<div>Last seen</div><div>Count</div><div>Agent</div><div>Code</div>"));
        assert!(html.contains("f.agent"));
    }

    /// An expired access token is not an error (the next request refreshes it), and a quota window
    /// whose reset time has passed is shown as reset, not as "resets in 0s".
    #[test]
    fn subscription_badges_do_not_call_a_refreshable_login_expired_or_a_passed_window_current() {
        let html = HTML.as_str();
        assert!(html.contains("refreshes on next use"));
        assert!(!html.contains("pill('warn', 'expired')"));
        assert!(html.contains("const okLogin = s.login === 'logged_in' || refreshesOnUse;"));
        assert!(html.contains("resetMs <= Date.now()"));
        assert!(html.contains("'reset (data from '"));
        assert!(html.contains("'quota as of '"));
        assert!(html.contains("'last refreshed '"));
        assert!(html.contains("agent-msg"));
        assert!(html.contains(".kv-name{flex-shrink:0;white-space:nowrap}"));
        assert!(html.contains(".meter b.stale"));
    }

    #[test]
    fn traffic_view_renders_side_by_side_attempts_timeline_and_live_attempts_as_text() {
        let html = HTML.as_str();
        assert!(html.contains("Upstream attempts in flight"));
        assert!(html.contains("id=\"now-attempts\""));
        assert!(html.contains("Takeover timeline"));
        assert!(html.contains("Client side"));
        assert!(html.contains("Upstream attempts"));
        assert!(html.contains("detail-sides"));
        assert!(html.contains("renderUpstreamAttempts"));
        assert!(html.contains("skipped reason"));
        assert!(html.contains("openLiveRequest"));
        assert!(html.contains("r.repair_text"));
        assert!(html.contains("r.repair_error"));
    }

    #[test]
    fn refresh_button_states_notices_and_header_match_contract() {
        let html = HTML.as_str();
        assert!(html.contains("refreshes every 2 s"));
        assert!(!html.contains("refreshes every 2 s · read only"));
        assert!(!html.contains("onclick="));

        let btn_pos = html
            .find("id=\"btn-subs-refresh\"")
            .expect("refresh button missing");
        let err_pos = html
            .find("id=\"subs-refresh-error\"")
            .expect("refresh error banner missing");
        let subs_pos = html
            .find("id=\"health-subs\"")
            .expect("health-subs container missing");
        assert!(
            btn_pos < subs_pos && err_pos < subs_pos,
            "refresh button and error banner must sit outside #health-subs"
        );
        assert!(html.contains("type=\"button\" id=\"btn-subs-refresh\""));
        assert!(html.contains(".btn-refresh:disabled{color:var(--color-text-muted);cursor:default}"));
        assert!(html.contains("/dashboard/api/usage/refresh"));
        assert!(html.contains("method: 'POST'"));
        assert!(html.contains("Refreshing…"));
        assert!(html.contains("Refresh ("));
        assert!(html.contains("Date.now()"));
        assert!(html.contains("! Not updated: "));
        assert!(html.contains("! Not updated."));
        assert!(html.contains("Showing the earlier figures."));
        assert!(html.contains("! Refresh failed: the gateway did not answer."));
        assert!(html.contains("! Refresh failed (status "));
        assert!(html.contains("refreshNotices"));

        let fn_start = html
            .find("async function refreshUsage()")
            .expect("refreshUsage missing");
        let fn_body = &html[fn_start..];
        let fn_end = fn_body
            .find("\n  }\n")
            .expect("refreshUsage closing brace missing");
        let refresh_fn = &fn_body[..fn_end];
        let after_fetch = &refresh_fn[refresh_fn
            .find("await fetch('/dashboard/api/usage/refresh'")
            .expect("refresh fetch missing")..];
        assert!(
            after_fetch.contains("if (!state.token) return;"),
            "refreshUsage must abort if locked out while fetch is in flight"
        );
        assert_eq!(
            after_fetch.matches("if (!state.token) return;").count(),
            3,
            "refreshUsage must check !state.token after fetch and after both await res.json() calls"
        );
    }

    #[test]
    fn locked_page_signin_and_signout_match_contract() {
        let html = HTML.as_str();
        assert!(!html.contains("<form"), "locked page must not use a <form>");

        for expected in [
            "Run gateway dashboard --show | clip and paste the result here, or open with gateway dashboard.",
            "Dashboard address or token",
            "id=\"btn-signin\"",
            "Remember on this browser",
            "Anyone using this browser profile can then open the dashboard.",
            "id=\"signin-msg\"",
            "id=\"btn-signout\"",
            "-webkit-text-security:disc",
            "CSS.supports('-webkit-text-security', 'disc')",
            "type = 'password'",
            "That is not a dashboard address or token.",
            "Signing in…",
            "The gateway refused that token.",
            "The gateway did not answer.",
            "Sign-in failed (status ",
            "The gateway did not answer. Retrying.",
            "SIGNOUT_MARKER_KEY",
            "SESSION_MARKER_KEY",
            "localStorage",
            "removeTokenIfMatches",
            "isOwnSessionStale",
            "tokenMarker",
            "curMarker !== (state.tokenMarker || '')",
            "authEpoch",
            "addEventListener('storage'",
        ] {
            assert!(
                html.contains(expected),
                "missing expected token {expected:?} in dashboard.html"
            );
        }

        let input_start = html
            .find("<input id=\"signin-token\"")
            .expect("signin-token input missing");
        let input_end = html[input_start..]
            .find('>')
            .expect("signin-token closing bracket missing");
        let input_tag = &html[input_start..=input_start + input_end];
        assert!(
            !input_tag.contains("name="),
            "signin input must have no name attr: {input_tag}"
        );
        for attr in [
            "type=\"text\"",
            "autocomplete=\"off\"",
            "autocapitalize=\"off\"",
            "autocorrect=\"off\"",
            "spellcheck=\"false\"",
            "data-1p-ignore",
            "data-lpignore=\"true\"",
        ] {
            assert!(
                input_tag.contains(attr),
                "signin input missing {attr}: {input_tag}"
            );
        }

        let chk_start = html
            .find("<input id=\"signin-remember\"")
            .expect("signin-remember checkbox missing");
        let chk_end = html[chk_start..]
            .find('>')
            .expect("signin-remember closing bracket missing");
        let chk_tag = &html[chk_start..=chk_start + chk_end];
        assert!(
            !chk_tag.contains("checked"),
            "remember checkbox must be off by default: {chk_tag}"
        );
    }
}
