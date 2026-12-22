//! The tool policy × agent table as types (plan §4.5; brief #004 decision 5).
//!
//! Claude's and Pi's flags decide which of their own tools exist; for AGY, which launches the same
//! way under every policy, the policy decides how the gateway answers its permission requests.
//! Nothing spawns these in P2: the adapters of P3/P4 use them.

use std::path::PathBuf;

use crate::policy::PolicyLevel;

/// An agent launched with per-policy flags (AGY uses [`agy_answer_mode`] instead).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeAgent {
    Claude,
    Pi,
}

/// How to launch a native agent under a policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchPlan {
    /// The policy's flags (the transport's fixed flags are added by the adapter).
    pub args: Vec<String>,
    /// Whether the agent's permission requests go to the policy engine (`policy::decide`).
    pub answers_permissions: bool,
    /// The agent's own tools under this policy, named in the protocol prompt.
    pub own_tools: Vec<&'static str>,
}

/// Claude's tools under `read-only`.
pub const CLAUDE_READ_ONLY_TOOLS: &[&str] = &["Read", "Glob", "Grep", "WebSearch", "WebFetch"];
/// Claude's tools under `all`: no Bash or PowerShell.
pub const CLAUDE_ALL_TOOLS: &[&str] = &["Read", "Glob", "Grep", "Edit", "Write", "WebSearch", "WebFetch"];
/// The tools named in the protocol prompt under `unrestricted`, where Claude has every tool
/// (INFERRED list of its main tools; the flags themselves don't limit them).
pub const CLAUDE_UNRESTRICTED_TOOLS: &[&str] = &[
    "Bash",
    "Read",
    "Glob",
    "Grep",
    "Edit",
    "Write",
    "WebSearch",
    "WebFetch",
];
/// Pi's read tools, allowed under `read-only` when Pi confines paths.
pub const PI_READ_TOOLS: &[&str] = &["read", "grep", "find", "ls"];
/// Pi's file tools (no `bash`), allowed under `all` when Pi confines paths.
pub const PI_FILE_TOOLS: &[&str] = &["read", "edit", "write", "grep", "find", "ls"];
/// Pi's built-in tools, all of which it has under `unrestricted`.
pub const PI_ALL_TOOLS: &[&str] = &["read", "bash", "edit", "write", "grep", "find", "ls"];

/// The launch flags for `kind` under `policy`.
///
/// - `confines_paths`: whether this Pi build keeps its file tools inside the directories (#001:
///   it doesn't, so Pi gets `--no-tools` until it does). Ignored for Claude.
/// - `dirs`: the conversation's directories; the first is the agent's cwd (set by the adapter),
///   and under `--restricted` Claude gets `--add-dir` for each further one.
pub fn launch_plan(
    kind: NativeAgent,
    policy: PolicyLevel,
    confines_paths: bool,
    dirs: &[PathBuf],
) -> LaunchPlan {
    match kind {
        NativeAgent::Claude => claude_plan(policy, dirs),
        NativeAgent::Pi => pi_plan(policy, confines_paths),
    }
}

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

fn claude_plan(policy: PolicyLevel, dirs: &[PathBuf]) -> LaunchPlan {
    let restricted = |tools: &[&'static str]| {
        let mut a = args(&["--restricted", "--tools", &tools.join(",")]);
        for dir in dirs.iter().skip(1) {
            a.push("--add-dir".to_string());
            a.push(dir.display().to_string());
        }
        LaunchPlan {
            args: a,
            answers_permissions: true,
            own_tools: tools.to_vec(),
        }
    };
    match policy {
        PolicyLevel::None => LaunchPlan {
            args: args(&["--restricted", "--tools", ""]),
            answers_permissions: true,
            own_tools: Vec::new(),
        },
        PolicyLevel::ReadOnly => restricted(CLAUDE_READ_ONLY_TOOLS),
        PolicyLevel::All => restricted(CLAUDE_ALL_TOOLS),
        PolicyLevel::Unrestricted => LaunchPlan {
            args: args(&["--dangerously-skip-permissions", "--setting-sources", "user"]),
            answers_permissions: false,
            own_tools: CLAUDE_UNRESTRICTED_TOOLS.to_vec(),
        },
    }
}

fn pi_plan(policy: PolicyLevel, confines_paths: bool) -> LaunchPlan {
    let no_tools = LaunchPlan {
        args: args(&["--no-tools", "--no-mcp"]),
        answers_permissions: false,
        own_tools: Vec::new(),
    };
    match policy {
        PolicyLevel::None => no_tools,
        PolicyLevel::ReadOnly if confines_paths => LaunchPlan {
            args: args(&["--tools", &PI_READ_TOOLS.join(","), "--no-mcp"]),
            answers_permissions: false,
            own_tools: PI_READ_TOOLS.to_vec(),
        },
        PolicyLevel::ReadOnly => no_tools,
        PolicyLevel::All if confines_paths => LaunchPlan {
            args: args(&["--tools", &PI_FILE_TOOLS.join(","), "--no-mcp"]),
            answers_permissions: false,
            own_tools: PI_FILE_TOOLS.to_vec(),
        },
        PolicyLevel::All => no_tools,
        PolicyLevel::Unrestricted => LaunchPlan {
            args: Vec::new(),
            answers_permissions: false,
            own_tools: PI_ALL_TOOLS.to_vec(),
        },
    }
}

/// How the gateway answers AGY's ACP `session/request_permission` under a policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgyAnswerMode {
    /// `none`: reject every request.
    RejectAll,
    /// `read-only` and `all`: ask the policy engine.
    PolicyEngine,
    /// `unrestricted`: allow every request (`allow_once`).
    AllowAll,
}

/// AGY's column of the table.
pub fn agy_answer_mode(policy: PolicyLevel) -> AgyAnswerMode {
    match policy {
        PolicyLevel::None => AgyAnswerMode::RejectAll,
        PolicyLevel::ReadOnly | PolicyLevel::All => AgyAnswerMode::PolicyEngine,
        PolicyLevel::Unrestricted => AgyAnswerMode::AllowAll,
    }
}
