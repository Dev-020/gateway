//! The one policy engine (plan §4.5; brief #004 decisions 4 and 6).
//!
//! - [`PolicyLevel`]: `none < read-only < all < unrestricted`. A profile's level is the ceiling; a
//!   request may only narrow it ([`narrow`]).
//! - [`decide`]: a pure answer to one permission request from an agent, given the conversation's
//!   directories. Both the AGY adapter (ACP `session/request_permission`) and the Claude adapter
//!   (its permission control requests) turn their agent's request into a [`PermissionRequest`].
//! - [`collect_acp_paths`]: every path an ACP request names, from the raw JSON, so a field the typed
//!   crate drops can't carry a path past the check.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::workspace::{self, Existence};

/// A tool policy, ordered from the narrowest to the widest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PolicyLevel {
    /// No agent tools at all.
    #[default]
    None,
    /// Read and search inside the directories, plus web search and fetch.
    ReadOnly,
    /// Read, search, edit, delete and move inside the directories, plus web search and fetch.
    /// No shell commands.
    All,
    /// Any path, every tool, no permission checks. Opt-in only.
    Unrestricted,
}

impl PolicyLevel {
    /// The config and header spelling of this level.
    pub fn as_str(self) -> &'static str {
        match self {
            PolicyLevel::None => "none",
            PolicyLevel::ReadOnly => "read-only",
            PolicyLevel::All => "all",
            PolicyLevel::Unrestricted => "unrestricted",
        }
    }
}

impl fmt::Display for PolicyLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The request header that narrows a profile's policy for one request.
pub const POLICY_HEADER: &str = "x-gateway-tool-policy";

/// Why a requested narrowing was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NarrowError {
    /// Not `none`, `read-only` or `all` (this includes `unrestricted`): a 400.
    #[error("X-Gateway-Tool-Policy must be one of: none, read-only, all")]
    Invalid,
    /// Wider than the profile's policy: a 403.
    #[error("X-Gateway-Tool-Policy '{requested}' is wider than this profile's policy '{ceiling}'")]
    Wider {
        requested: PolicyLevel,
        ceiling: PolicyLevel,
    },
}

/// The effective policy of a request: the profile's, or the header's if it is no wider.
///
/// The header accepts `none`, `read-only` and `all` (surrounding spaces and ASCII case ignored);
/// `unrestricted` is never reachable this way.
pub fn narrow(ceiling: PolicyLevel, header: Option<&str>) -> Result<PolicyLevel, NarrowError> {
    let Some(raw) = header else {
        return Ok(ceiling);
    };
    let value = raw.trim();
    let requested = if value.eq_ignore_ascii_case("none") {
        PolicyLevel::None
    } else if value.eq_ignore_ascii_case("read-only") {
        PolicyLevel::ReadOnly
    } else if value.eq_ignore_ascii_case("all") {
        PolicyLevel::All
    } else {
        return Err(NarrowError::Invalid);
    };
    if requested > ceiling {
        return Err(NarrowError::Wider { requested, ceiling });
    }
    Ok(requested)
}

/// What an agent asks permission for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionKind {
    Read,
    Search,
    Edit,
    Delete,
    Move,
    Fetch,
    WebSearch,
    Execute,
    SwitchMode,
    Other,
    /// A kind this engine doesn't know: rejected unless `unrestricted`.
    Unknown(String),
}

impl PermissionKind {
    /// Map an ACP `ToolKind` string (`read`, `edit`, `delete`, `move`, `search`, `execute`,
    /// `think`, `fetch`, `switch_mode`, `other`) or the engine's `web_search` to a kind.
    pub fn parse(s: &str) -> Self {
        match s {
            "read" => PermissionKind::Read,
            "search" => PermissionKind::Search,
            "edit" => PermissionKind::Edit,
            "delete" => PermissionKind::Delete,
            "move" => PermissionKind::Move,
            "fetch" => PermissionKind::Fetch,
            "web_search" => PermissionKind::WebSearch,
            "execute" => PermissionKind::Execute,
            "switch_mode" => PermissionKind::SwitchMode,
            "other" => PermissionKind::Other,
            other => PermissionKind::Unknown(other.to_string()),
        }
    }
}

/// One permission request, in the engine's terms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionRequest {
    pub kind: PermissionKind,
    /// Every local path the request names, as the agent wrote them.
    pub paths: Vec<String>,
    /// The URL of a web request, if any (`fetch` needs one).
    pub url: Option<String>,
    /// The query of a web search, if any (`web_search` needs a query or a URL).
    pub query: Option<String>,
}

impl PermissionRequest {
    /// Build a request from a raw ACP `session/request_permission` message (or its `params`, or
    /// its `toolCall`). A missing `kind` becomes `Unknown("")`.
    pub fn from_acp(raw: &serde_json::Value) -> Self {
        let call = acp_tool_call(raw);
        let kind = call
            .get("kind")
            .and_then(|k| k.as_str())
            .map(PermissionKind::parse)
            .unwrap_or_else(|| PermissionKind::Unknown(String::new()));
        let field = |names: [&str; 3]| {
            ["rawInput", "args"].iter().find_map(|obj| {
                let obj = call.get(*obj)?;
                names
                    .iter()
                    .find_map(|k| obj.get(*k).and_then(|v| v.as_str()).map(str::to_string))
            })
        };
        PermissionRequest {
            kind,
            paths: collect_acp_paths(raw),
            url: field(["url", "Url", "URL"]),
            query: field(["query", "Query", "q"]),
        }
    }
}

/// The engine's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Reject(String),
}

impl Decision {
    pub fn is_allow(&self) -> bool {
        matches!(self, Decision::Allow)
    }
}

fn reject(reason: impl Into<String>) -> Decision {
    Decision::Reject(reason.into())
}

/// Path components that agents and tools read their configuration from: under `all`, editing,
/// deleting or moving anything below one of them is rejected (reads are allowed).
pub const PROTECTED_DIRS: &[&str] = &[".git", ".claude", ".gemini", ".pi", ".agents", ".vscode", ".idea"];

/// File names that are protected the same way.
pub const PROTECTED_FILES: &[&str] = &[".mcp.json", ".gitmodules", ".gitattributes"];

/// Answer one permission request.
///
/// `dirs` are the conversation's directories, already resolved by [`workspace::resolve`] (the
/// config loader does this for `workspace_dirs`).
pub fn decide(policy: PolicyLevel, dirs: &[PathBuf], req: &PermissionRequest) -> Decision {
    match policy {
        PolicyLevel::Unrestricted => return Decision::Allow,
        PolicyLevel::None => return reject("the tool policy is 'none'"),
        PolicyLevel::ReadOnly | PolicyLevel::All => {}
    }

    match &req.kind {
        PermissionKind::Read | PermissionKind::Search => check_paths(dirs, req, Existence::MustExist, false),
        PermissionKind::Edit | PermissionKind::Delete | PermissionKind::Move => {
            if policy != PolicyLevel::All {
                return reject(format!(
                    "'{}' is not allowed under '{policy}'",
                    kind_name(&req.kind)
                ));
            }
            let existence = match req.kind {
                PermissionKind::Delete => Existence::MustExist,
                _ => Existence::ParentMustExist,
            };
            check_paths(dirs, req, existence, true)
        }
        PermissionKind::Fetch | PermissionKind::WebSearch => {
            if !req.paths.is_empty() {
                return reject("a web request may not name a local path");
            }
            match req.url.as_deref() {
                Some(url) if is_web_url(url) => Decision::Allow,
                Some(_) => reject("a web request needs an http or https URL"),
                // A web search needs no URL (Claude's WebSearch sends only a query).
                None if req.kind == PermissionKind::WebSearch
                    && req.query.as_deref().is_some_and(|q| !q.trim().is_empty()) =>
                {
                    Decision::Allow
                }
                None if req.kind == PermissionKind::WebSearch => {
                    reject("a web search needs a query or a URL")
                }
                None => reject("a fetch needs a URL"),
            }
        }
        PermissionKind::Execute
        | PermissionKind::SwitchMode
        | PermissionKind::Other
        | PermissionKind::Unknown(_) => reject(format!(
            "'{}' is only allowed under 'unrestricted'",
            kind_name(&req.kind)
        )),
    }
}

fn kind_name(kind: &PermissionKind) -> &str {
    match kind {
        PermissionKind::Read => "read",
        PermissionKind::Search => "search",
        PermissionKind::Edit => "edit",
        PermissionKind::Delete => "delete",
        PermissionKind::Move => "move",
        PermissionKind::Fetch => "fetch",
        PermissionKind::WebSearch => "web_search",
        PermissionKind::Execute => "execute",
        PermissionKind::SwitchMode => "switch_mode",
        PermissionKind::Other => "other",
        PermissionKind::Unknown(s) => s,
    }
}

fn is_web_url(url: &str) -> bool {
    let lower = url.trim().to_ascii_lowercase();
    ["http://", "https://"]
        .iter()
        .any(|scheme| lower.strip_prefix(scheme).is_some_and(|rest| !rest.is_empty()))
}

/// Every path must resolve and lie inside one of `dirs`; there must be at least one. For every
/// kind but `move`, the paths are one location written in several fields, so they must agree.
fn check_paths(dirs: &[PathBuf], req: &PermissionRequest, existence: Existence, writes: bool) -> Decision {
    if req.paths.is_empty() {
        return reject(format!("'{}' names no path", kind_name(&req.kind)));
    }
    let mut resolved: Vec<PathBuf> = Vec::with_capacity(req.paths.len());
    for raw in &req.paths {
        match workspace::resolve(raw, existence) {
            Ok(p) => resolved.push(p),
            Err(e) => return reject(e.to_string()),
        }
    }
    if req.kind != PermissionKind::Move
        && let Some(first) = resolved.first()
        && resolved.iter().any(|p| !same_path(p, first))
    {
        return reject("the request's paths disagree");
    }
    for path in &resolved {
        let Some(dir) = dirs.iter().find(|d| workspace::is_inside(path, d)) else {
            return reject(format!(
                "'{}' is outside the workspace directories",
                path.display()
            ));
        };
        if writes && is_protected(path, dir) {
            return reject(format!("'{}' is a protected path", path.display()));
        }
    }
    Decision::Allow
}

fn same_path(a: &Path, b: &Path) -> bool {
    workspace::is_inside(a, b) && workspace::is_inside(b, a)
}

/// Whether a path inside `dir` is, or lies below, a protected name (checked below `dir` only, so
/// a workspace that itself lives under such a folder still works).
fn is_protected(path: &Path, dir: &Path) -> bool {
    let Some(parts) = workspace::relative_components(path, dir) else {
        return true;
    };
    let last = parts.len().saturating_sub(1);
    parts.iter().enumerate().any(|(i, part)| {
        let trimmed = part.trim_end_matches(['.', ' ']);
        PROTECTED_DIRS.iter().any(|p| trimmed.eq_ignore_ascii_case(p))
            || (i == last && PROTECTED_FILES.iter().any(|p| trimmed.eq_ignore_ascii_case(p)))
    })
}

/// The `toolCall` object of an ACP permission request, given the message, its `params`, or the
/// `toolCall` itself.
fn acp_tool_call(raw: &serde_json::Value) -> &serde_json::Value {
    if let Some(call) = raw.get("params").and_then(|p| p.get("toolCall")) {
        return call;
    }
    if let Some(call) = raw.get("toolCall") {
        return call;
    }
    raw
}

/// Every path an ACP permission request names: `rawInput.{Path,path,AbsolutePath}`,
/// `locations[].path`, and, because #001's raw requests carry them too, `args.{Path,path,
/// AbsolutePath}` and `content[].path`. Accepts the message, its `params` or its `toolCall`.
pub fn collect_acp_paths(raw: &serde_json::Value) -> Vec<String> {
    let call = acp_tool_call(raw);
    let mut out = Vec::new();
    for field in ["rawInput", "args"] {
        if let Some(obj) = call.get(field) {
            for key in ["Path", "path", "AbsolutePath"] {
                if let Some(p) = obj.get(key).and_then(|v| v.as_str()) {
                    out.push(p.to_string());
                }
            }
        }
    }
    for list in ["locations", "content"] {
        if let Some(items) = call.get(list).and_then(|v| v.as_array()) {
            for item in items {
                if let Some(p) = item.get("path").and_then(|v| v.as_str()) {
                    out.push(p.to_string());
                }
            }
        }
    }
    out
}
