//! Dashboard JSON APIs under `/dashboard/api/`.
//!
//! `GET /dashboard/api/{now,health,traffic,traffic/<id>}` read only local state and never call a
//! provider, run a key command, start an agent or change state.
//! `POST /dashboard/api/usage/refresh` queries configured subscription providers for live quota
//! figures and saves them (one run at a time, 60 s apart). Every answer goes through traffic
//! redaction, so no token or key is in it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderValue, StatusCode, Uri, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use serde_json::{Value, json};

use crate::adapters::AgentKind;
use crate::api::AppState;
use crate::keys::{KeyResolver, KeySource};
use crate::supervisor::job;
use crate::traffic::redact::redact_value;

use super::index::{Summary, TrafficIndex};
use super::refresh::{REFRESH_SUB_TIMEOUT, RefreshBlocked, RefreshTarget, refresh_all};
use super::{Dashboard, access};

/// How many records a list holds when the request names no limit, and at most.
const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 500;

/// The dashboard's routes, each behind its [`access`] layer. `any` so that the guard, not the
/// router, answers other methods (after checking the `Host`).
pub fn routes(state: Arc<AppState>) -> Router<Arc<AppState>> {
    let api = Router::new()
        .route("/dashboard/api/now", any(now))
        .route("/dashboard/api/health", any(health))
        .route("/dashboard/api/traffic", any(traffic_list))
        .route("/dashboard/api/traffic/{id}", any(traffic_one))
        .route_layer(middleware::from_fn_with_state(state.clone(), access::guard));
    let refresh = Router::new()
        .route("/dashboard/api/usage/refresh", any(usage_refresh))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            access::refresh_guard,
        ));
    let page = Router::new()
        .route("/dashboard", any(super::page::index))
        .route_layer(middleware::from_fn_with_state(state, access::page_guard));
    api.merge(refresh).merge(page)
}

fn reply_status(state: &AppState, status: StatusCode, mut body: Value) -> Response {
    redact_value(&mut body, &state.secrets.snapshot());
    (status, axum::Json(body)).into_response()
}

fn reply(state: &AppState, body: Value) -> Response {
    reply_status(state, StatusCode::OK, body)
}

async fn usage_refresh(State(state): State<Arc<AppState>>) -> Response {
    let Some(dashboard) = state.dashboard.clone() else {
        return not_found();
    };
    let permit = match dashboard.refresh.try_start(Instant::now()) {
        Ok(permit) => permit,
        Err(RefreshBlocked::Busy) => {
            return reply_status(
                &state,
                StatusCode::CONFLICT,
                json!({ "error": "a refresh is already running" }),
            );
        }
        Err(RefreshBlocked::TooSoon(secs)) => {
            let mut resp = reply_status(
                &state,
                StatusCode::TOO_MANY_REQUESTS,
                json!({
                    "error": "refreshed too recently",
                    "retry_after_seconds": secs,
                }),
            );
            if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                resp.headers_mut().insert(header::RETRY_AFTER, val);
            }
            return resp;
        }
    };

    let targets: Vec<RefreshTarget> = dashboard
        .subscriptions
        .iter()
        .map(|sub| RefreshTarget {
            name: sub.name.clone(),
            store: sub.store.clone(),
            provider: state.subscriptions.get(&sub.name).cloned(),
        })
        .collect();

    // Detached so a closed client connection cannot cancel an in-flight provider refresh.
    let handle = tokio::spawn(async move {
        let _permit = permit;
        let results = refresh_all(targets, REFRESH_SUB_TIMEOUT).await;
        let summary = results
            .iter()
            .map(|r| format!("{}={}", r.name, r.result.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        tracing::info!(subscriptions = %summary, "dashboard usage refresh finished");
        results
    });
    let Ok(results) = handle.await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };

    let retry_after_seconds = dashboard.refresh.retry_after_seconds(Instant::now());
    reply(
        &state,
        json!({
            "subscriptions": results,
            "retry_after_seconds": retry_after_seconds,
        }),
    )
}

fn not_found() -> Response {
    StatusCode::NOT_FOUND.into_response()
}

async fn now(State(state): State<Arc<AppState>>) -> Response {
    let Some(dashboard) = state.dashboard.as_ref() else {
        return not_found();
    };
    let requests: Vec<Value> = dashboard
        .live
        .snapshot()
        .into_iter()
        .map(|r| {
            json!({
                "id": r.id,
                "profile": r.profile,
                "model": r.model,
                "route": r.route,
                "age_ms": r.age_ms,
                "stream": r.stream,
                "state": if r.streaming { "streaming" } else { "waiting" },
            })
        })
        .collect();
    let attempts: Vec<Value> = dashboard
        .live_attempts
        .snapshot()
        .into_iter()
        .map(|a| {
            json!({
                "parent": a.parent,
                "n": a.n,
                "tier": a.tier,
                "name": a.name,
                "model": a.model,
                "age_ms": a.age_ms,
                "bytes": a.bytes,
                "streaming": a.streaming,
            })
        })
        .collect();
    let sessions: Vec<Value> = state
        .supervisor
        .sessions_snapshot()
        .into_iter()
        .map(|s| {
            json!({
                "agent": s.agent,
                "profile": s.profile,
                "conversation": s.conversation,
                "state": s.state.as_str(),
                "idle_seconds": s.idle.map(|d| d.as_secs()),
                "turns": s.turns,
            })
        })
        .collect();
    let queues: Vec<Value> = state
        .conversations
        .queue_snapshot()
        .into_iter()
        .map(|q| {
            json!({
                "profile": q.profile,
                "conversation": q.conversation,
                "waiting": q.waiting,
                "oldest_age_ms": u64::try_from(q.oldest_age.as_millis()).unwrap_or(u64::MAX),
            })
        })
        .collect();
    let mut cooldowns: Vec<Value> = state
        .passthrough
        .cooldown_snapshot()
        .into_iter()
        .map(|(chain, entry, left)| {
            let model = state.config.chains.get(&chain).and_then(|c| c.models.get(entry));
            json!({
                "kind": "chain",
                "chain": chain,
                "entry": entry,
                "model": model,
                // Rounded up: an entry that is still listed is not at zero.
                "remaining_seconds": left.as_secs() + u64::from(left.subsec_nanos() > 0),
            })
        })
        .collect();
    for (kind, cd) in state.conversations.health_cache().cooldown_snapshot() {
        cooldowns.push(json!({
            "kind": "agent",
            "agent": kind.to_string(),
            "code": cd.code,
            "count": cd.count,
            "trial_in_flight": cd.trial_in_flight,
            "remaining_seconds": cd.remaining.as_secs() + u64::from(cd.remaining.subsec_nanos() > 0),
        }));
    }
    reply(
        &state,
        json!({
            "requests": requests,
            "attempts": attempts,
            "sessions": sessions,
            "queues": queues,
            "cooldowns": cooldowns,
        }),
    )
}

/// The agents the configuration names, with what each adapter says about itself now. The checks
/// look at files and `PATH`; none starts a process.
async fn agents_health(state: &AppState) -> Vec<Value> {
    let mut names: BTreeSet<&str> = state.config.agents.keys().map(String::as_str).collect();
    for profile in state.config.profiles.values() {
        names.extend(profile.allowed_agents.iter().map(String::as_str));
    }
    let routing = state.conversations.health_cache();
    let cooling = routing.cooldown_snapshot();
    let mut out = Vec::new();
    for name in names {
        let Ok(kind) = name.parse::<AgentKind>() else {
            continue;
        };
        let (registered, healthy, message) = match state.supervisor.get_adapter(&kind) {
            Ok(adapter) => {
                let health = adapter.health().await;
                // A message about the key command can quote its whole command line.
                let message = health.message.map(|m| {
                    if m.contains("key command") || m.contains("key script") {
                        "the key command is not usable".to_string()
                    } else {
                        m
                    }
                });
                (true, health.available, message)
            }
            Err(_) => (false, false, None),
        };
        out.push(json!({
            "agent": name,
            "registered": registered,
            "healthy": healthy,
            "message": message,
            // A failed start or turn keeps the router away for a while.
            "recently_failed": !routing.is_healthy(&kind),
            "cooling": cooling.iter().find(|(k, _)| *k == kind).map(|(_, cd)| json!({
                "code": cd.code,
                "trial_in_flight": cd.trial_in_flight,
            })),
        }));
    }
    out
}

/// Login state and quota windows from what is on disk. `health` itself calls no provider and
/// refreshes no token: Anthropic's windows are as of the last reply that carried them or the last
/// refresh (`gateway usage` or `POST /dashboard/api/usage/refresh`), and Antigravity's as of the
/// last `gateway usage` or dashboard refresh.
async fn subscriptions_health(dashboard: &Dashboard) -> Vec<Value> {
    let mut out = Vec::new();
    for sub in &dashboard.subscriptions {
        let now = sub.store.now_unix();
        let (login, expires_in, eligibility) = match sub.store.status().await {
            Ok(None) => ("not_logged_in", None, None),
            Ok(Some(t)) => {
                let eligibility = crate::subscriptions::format_eligibility_status(t.eligibility.as_deref());
                if t.expires_at_unix > now {
                    ("logged_in", Some(t.expires_at_unix - now), eligibility)
                } else {
                    ("expired_refreshable", None, eligibility)
                }
            }
            Err(_) => ("error", None, None),
        };
        let quota = match sub.store.read_usage_cache().await {
            Ok(Some(snap)) => Some(json!({
                "captured_at": crate::subscriptions::format_unix_rfc3339(snap.captured_at_unix),
                "windows": crate::subscriptions::windows_from_snapshot(&snap),
            })),
            _ => None,
        };
        out.push(json!({
            "name": sub.name,
            "type": sub.kind.as_str(),
            "login": login,
            "expires_in_seconds": expires_in,
            "eligibility": eligibility,
            "quota": quota,
        }));
    }
    out
}

/// The total size of the files directly in `dir` (0 when it does not exist).
fn folder_size(dir: &Path) -> u64 {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            // Asked of the file itself: on Windows a listing shows the old size of an open file.
            .filter_map(|e| std::fs::metadata(e.path()).ok())
            .filter(std::fs::Metadata::is_file)
            .map(|m| m.len())
            .sum()
    })
}

/// What `health` reads from the file system and the OS.
struct Disk {
    upstreams: Vec<Value>,
    traffic_bytes: u64,
    logs_bytes: u64,
    own_memory: Option<u64>,
    child_memory: Option<(usize, u64)>,
}

fn read_disk(state: &AppState, data_dir: &Path) -> Disk {
    let upstreams = state
        .config
        .models
        .iter()
        .map(|(name, up)| {
            let host = reqwest::Url::parse(up.base_url())
                .ok()
                .and_then(|u| u.host_str().map(str::to_string));
            let keys: Vec<Value> = up
                .key_sources()
                .unwrap_or_default()
                .iter()
                .enumerate()
                .map(|(i, source)| {
                    let resolves = match source {
                        // Never run for the page: only what a request already found out.
                        KeySource::Command(_) => match state.passthrough.key_state(name, i) {
                            Some(true) => "ok",
                            Some(false) => "failed",
                            None => "not_checked",
                        },
                        _ if KeyResolver::try_resolve_static(source).is_some() => "ok",
                        _ => "missing",
                    };
                    json!({"kind": source.kind(), "state": resolves})
                })
                .collect();
            json!({"name": name, "host": host, "keys": keys})
        })
        .collect();
    Disk {
        upstreams,
        traffic_bytes: folder_size(&data_dir.join("traffic")),
        logs_bytes: folder_size(&data_dir.join("logs")),
        own_memory: job::own_private_bytes(),
        child_memory: job::child_processes_memory(),
    }
}

async fn health(State(state): State<Arc<AppState>>) -> Response {
    let Some(dashboard) = state.dashboard.clone() else {
        return not_found();
    };
    let agents = agents_health(&state).await;
    let subscriptions = subscriptions_health(&dashboard).await;
    let disk = {
        let state = state.clone();
        let data_dir = dashboard.data_dir.clone();
        tokio::task::spawn_blocking(move || read_disk(&state, &data_dir)).await
    };
    let Ok(disk) = disk else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let failures: Vec<Value> = dashboard
        .live
        .failures()
        .into_iter()
        .map(|f| json!({"agent": f.agent, "code": f.code, "count": f.count, "last_ts": f.last_ts}))
        .collect();
    reply(
        &state,
        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_seconds": dashboard.started.elapsed().as_secs(),
            "port": dashboard.port,
            "config_loaded_at": dashboard.loaded_at,
            "profiles": state.config.profiles.len(),
            "agents": agents,
            "subscriptions": subscriptions,
            "upstreams": disk.upstreams,
            "recent_failures": failures,
            "traffic": {
                "capture": state.traffic.is_enabled(),
                "dropped_records": state.traffic.dropped(),
                "write_errors": state.traffic.io_errors(),
                "size_bytes": disk.traffic_bytes,
            },
            "logs": {"size_bytes": disk.logs_bytes},
            "memory": {
                "gateway_private_bytes": disk.own_memory,
                "children": disk.child_memory.map(|(processes, bytes)| json!({
                    "processes": processes,
                    "private_bytes": bytes,
                })),
            },
        }),
    )
}

/// The filters of a traffic list. An empty value is the same as none.
struct Filters {
    profile: Option<String>,
    model: Option<String>,
    status: Option<String>,
    /// Milliseconds since 1970, both ends included.
    since: Option<i64>,
    until: Option<i64>,
    limit: usize,
}

impl Filters {
    fn parse(uri: &Uri) -> Option<Self> {
        let Query(mut q) = Query::<HashMap<String, String>>::try_from_uri(uri).ok()?;
        let mut take = |k: &str| q.remove(k).filter(|v| !v.is_empty());
        let status = take("status");
        if let Some(s) = &status
            && !matches!(s.as_str(), "ok" | "error" | "cancelled")
        {
            return None;
        }
        let since = match take("since") {
            Some(s) => Some(parse_time(&s, false)?),
            None => None,
        };
        let until = match take("until") {
            Some(s) => Some(parse_time(&s, true)?),
            None => None,
        };
        let limit = match take("limit") {
            Some(s) => s.parse::<usize>().ok()?.clamp(1, MAX_LIMIT),
            None => DEFAULT_LIMIT,
        };
        Some(Self {
            profile: take("profile"),
            model: take("model"),
            status,
            since,
            until,
            limit,
        })
    }

    fn matches(&self, s: &Summary) -> bool {
        if self.profile.as_ref().is_some_and(|p| *p != s.profile)
            || self.model.is_some() && self.model != s.model
            || self.status.as_ref().is_some_and(|v| *v != s.status)
        {
            return false;
        }
        if self.since.is_none() && self.until.is_none() {
            return true;
        }
        parse_time(&s.ts, false)
            .is_some_and(|t| self.since.is_none_or(|from| t >= from) && self.until.is_none_or(|to| t <= to))
    }
}

/// UTC `YYYY-MM-DD` (the start of the day, or its end) or `YYYY-MM-DDTHH:MM[:SS[.mmm]]Z`, in
/// milliseconds since 1970.
fn parse_time(s: &str, end_of_day: bool) -> Option<i64> {
    fn number(s: &str, digits: usize) -> Option<u32> {
        (s.len() == digits && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse().ok())
            .flatten()
    }
    let (date, time) = match s.split_once('T') {
        Some((d, t)) => (d, Some(t.strip_suffix('Z')?)),
        None => (s, None),
    };
    let mut parts = date.split('-');
    let year = number(parts.next()?, 4)?;
    let month = number(parts.next()?, 2)?;
    let day = number(parts.next()?, 2)?;
    if parts.next().is_some() {
        return None;
    }
    let days = crate::serve_log::days_from_civil(i64::from(year), month, day)?;
    let start = days * 86_400_000;
    let Some(time) = time else {
        return Some(if end_of_day { start + 86_399_999 } else { start });
    };
    let (clock, millis) = match time.split_once('.') {
        Some((c, m)) => (c, number(m, 3)?),
        None => (time, 0),
    };
    let mut parts = clock.split(':');
    let hour = number(parts.next()?, 2)?;
    let minute = number(parts.next()?, 2)?;
    let second = match parts.next() {
        Some(v) => number(v, 2)?,
        None => 0,
    };
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some(start + i64::from((hour * 3600 + minute * 60 + second) * 1000 + millis))
}

/// A conversation of one profile; a record without one is in no group.
type Group = (String, String);

fn group_of(s: &Summary) -> Option<Group> {
    Some((s.profile.clone(), s.conversation.clone()?))
}

struct GroupInfo {
    requests: usize,
    first_ts: String,
    last_ts: String,
    repeated: bool,
}

/// The newest matching records, without bodies, and their conversations. A tool call is marked
/// `repeated` when the same name and arguments appear more than once in its conversation.
fn list(index: &TrafficIndex, filters: &Filters) -> (Vec<Value>, Vec<Value>, usize) {
    let mut calls: HashMap<(Group, &str, &str), usize> = HashMap::new();
    for s in index.summaries() {
        if let Some(group) = group_of(s) {
            for call in &s.tool_calls {
                *calls
                    .entry((group.clone(), &call.name, &call.args_hash))
                    .or_default() += 1;
            }
        }
    }
    let repeated_in = |s: &Summary, name: &str, hash: &str| {
        group_of(s).is_some_and(|g| calls.get(&(g, name, hash)).is_some_and(|n| *n > 1))
    };

    let mut matching: Vec<&Summary> = index.summaries().rev().filter(|s| filters.matches(s)).collect();
    // Written in the order they finished; the sort only settles a day boundary.
    matching.sort_by(|a, b| b.ts.cmp(&a.ts));
    let matched = matching.len();
    matching.truncate(filters.limit);

    let records: Vec<Value> = matching
        .iter()
        .map(|s| {
            let mut any_repeated = false;
            let tool_calls: Vec<Value> = s
                .tool_calls
                .iter()
                .map(|c| {
                    let repeated = repeated_in(s, &c.name, &c.args_hash);
                    any_repeated |= repeated;
                    json!({"name": c.name, "args_hash": c.args_hash, "repeated": repeated})
                })
                .collect();
            json!({
                "id": s.id,
                "ts": s.ts,
                "profile": s.profile,
                "conversation": s.conversation,
                "model": s.model,
                "answered_by": s.answered_by,
                "status": s.status,
                "http_status": s.http_status,
                "duration_ms": s.duration_ms,
                "stream": s.stream,
                "usage": s.usage,
                "finish_reason": s.finish_reason,
                "tool_calls": tool_calls,
                "repeated": any_repeated,
                "truncated": s.truncated,
            })
        })
        .collect();

    // The conversations on this page, counted over everything indexed.
    let listed: BTreeSet<Group> = matching.iter().filter_map(|s| group_of(s)).collect();
    let mut groups: BTreeMap<Group, GroupInfo> = BTreeMap::new();
    for s in index.summaries() {
        let Some(group) = group_of(s).filter(|g| listed.contains(g)) else {
            continue;
        };
        let repeated = s.tool_calls.iter().any(|c| repeated_in(s, &c.name, &c.args_hash));
        let info = groups.entry(group).or_insert_with(|| GroupInfo {
            requests: 0,
            first_ts: s.ts.clone(),
            last_ts: s.ts.clone(),
            repeated: false,
        });
        info.requests += 1;
        info.repeated |= repeated;
        if s.ts < info.first_ts {
            info.first_ts.clone_from(&s.ts);
        }
        if s.ts > info.last_ts {
            info.last_ts.clone_from(&s.ts);
        }
    }
    let conversations = groups
        .into_iter()
        .map(|((profile, conversation), g)| {
            json!({
                "profile": profile,
                "conversation": conversation,
                "requests": g.requests,
                "first_ts": g.first_ts,
                "last_ts": g.last_ts,
                "repeated": g.repeated,
            })
        })
        .collect();
    (records, conversations, matched)
}

async fn traffic_list(State(state): State<Arc<AppState>>, uri: Uri) -> Response {
    let Some(dashboard) = state.dashboard.clone() else {
        return not_found();
    };
    let Some(filters) = Filters::parse(&uri) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let index = dashboard.traffic_index.clone();
    let read = tokio::task::spawn_blocking(move || {
        let mut index = index.lock().unwrap_or_else(|e| e.into_inner());
        index.refresh();
        let (records, conversations, matched) = list(&index, &filters);
        json!({
            "records": records,
            "conversations": conversations,
            "matched": matched,
            "indexed": index.len(),
            "older_not_indexed": index.has_older(),
            "size_bytes": index.size_bytes(),
        })
    })
    .await;
    let Ok(mut body) = read else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    body["capture"] = json!(state.traffic.is_enabled());
    body["keep_days"] = json!(state.config.dashboard.keep_days);
    body["max_mb"] = json!(state.config.dashboard.max_mb);
    reply(&state, body)
}

/// `tr_` and 24 lower-case hex characters: what [`crate::traffic::new_request_id`] makes.
fn is_record_id(id: &str) -> bool {
    id.strip_prefix("tr_")
        .is_some_and(|hex| hex.len() == 24 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

async fn traffic_one(
    State(state): State<Arc<AppState>>,
    id: Result<UrlPath<String>, PathRejection>,
) -> Response {
    let Some(dashboard) = state.dashboard.clone() else {
        return not_found();
    };
    let id = match id {
        Ok(UrlPath(id)) if is_record_id(&id) => id,
        // A rejection's text quotes the request: answer with the status alone.
        _ => return not_found(),
    };
    let index = dashboard.traffic_index.clone();
    let read = tokio::task::spawn_blocking(move || {
        let mut index = index.lock().unwrap_or_else(|e| e.into_inner());
        index.record_with_attempts(&id).and_then(|(record, attempts)| {
            let mut obj = serde_json::to_value(record).ok()?;
            if let Some(map) = obj.as_object_mut() {
                map.insert(
                    "attempts".to_string(),
                    serde_json::to_value(attempts).unwrap_or_else(|_| json!([])),
                );
            }
            Some(obj)
        })
    })
    .await;
    match read {
        Ok(Some(record)) => reply(&state, record),
        Ok(None) => not_found(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_parsed_as_utc_milliseconds() {
        let day = 20_804_i64 * 86_400_000; // 2026-12-17
        assert_eq!(parse_time("2026-12-17", false), Some(day));
        assert_eq!(parse_time("2026-12-17", true), Some(day + 86_399_999));
        assert_eq!(parse_time("2026-12-17T12:00Z", false), Some(day + 43_200_000));
        assert_eq!(parse_time("2026-12-17T12:00:01Z", false), Some(day + 43_201_000));
        assert_eq!(
            parse_time("2026-12-17T12:00:00.250Z", false),
            Some(day + 43_200_250)
        );
        for bad in [
            "",
            "yesterday",
            "2026-13-01",
            "2026-02-30",
            "2026-12-17T12:00",
            "2026-12-17T24:00Z",
            "2026-12-17T12:00:00.5Z",
            "2026-12-17T12Z",
            "+026-12-17",
        ] {
            assert_eq!(parse_time(bad, false), None, "{bad}");
        }
    }

    #[test]
    fn only_our_record_ids_are_accepted() {
        assert!(is_record_id(&crate::traffic::new_request_id()));
        for bad in [
            "tr_",
            "tr_0123456789abcdef0123456",
            "tr_0123456789abcdef012345678",
            "tr_0123456789ABCDEF01234567",
            "tr_..%2F0123456789abcdef012",
            "../../gateway.toml",
        ] {
            assert!(!is_record_id(bad), "{bad}");
        }
    }
}
