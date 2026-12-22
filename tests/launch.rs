//! The tool policy × agent table (`src/launch.rs`; plan §4.5 table; brief #004 decision 5):
//! one test per cell.

use std::path::PathBuf;

use gateway::launch::{AgyAnswerMode, LaunchPlan, NativeAgent, agy_answer_mode, launch_plan};
use gateway::policy::PolicyLevel;

fn dirs() -> Vec<PathBuf> {
    vec![
        PathBuf::from(r"C:\work\first"),
        PathBuf::from(r"C:\work\second"),
        PathBuf::from(r"D:\third dir"),
    ]
}

fn plan(kind: NativeAgent, policy: PolicyLevel, confines: bool) -> LaunchPlan {
    launch_plan(kind, policy, confines, &dirs())
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

// ----- Claude -----

#[test]
fn claude_none() {
    let p = plan(NativeAgent::Claude, PolicyLevel::None, false);
    assert_eq!(p.args, strs(&["--restricted", "--tools", ""]));
    assert!(
        p.answers_permissions,
        "any permission request is answered (rejected) by the engine"
    );
    assert!(p.own_tools.is_empty());
}

#[test]
fn claude_read_only() {
    let p = plan(NativeAgent::Claude, PolicyLevel::ReadOnly, false);
    assert_eq!(
        p.args,
        strs(&[
            "--restricted",
            "--tools",
            "Read,Glob,Grep,WebSearch,WebFetch",
            "--add-dir",
            r"C:\work\second",
            "--add-dir",
            r"D:\third dir",
        ])
    );
    assert!(p.answers_permissions);
    assert_eq!(p.own_tools, vec!["Read", "Glob", "Grep", "WebSearch", "WebFetch"]);
}

#[test]
fn claude_all() {
    let p = plan(NativeAgent::Claude, PolicyLevel::All, false);
    assert_eq!(
        p.args,
        strs(&[
            "--restricted",
            "--tools",
            "Read,Glob,Grep,Edit,Write,WebSearch,WebFetch",
            "--add-dir",
            r"C:\work\second",
            "--add-dir",
            r"D:\third dir",
        ])
    );
    assert!(p.answers_permissions);
    assert!(
        !p.own_tools.contains(&"Bash") && !p.own_tools.contains(&"PowerShell"),
        "no shell under all"
    );
    assert_eq!(
        p.own_tools,
        vec!["Read", "Glob", "Grep", "Edit", "Write", "WebSearch", "WebFetch"]
    );

    // One directory: no --add-dir (the first is the cwd).
    let single = launch_plan(NativeAgent::Claude, PolicyLevel::All, false, &dirs()[..1]);
    assert!(!single.args.iter().any(|a| a == "--add-dir"));
}

#[test]
fn claude_unrestricted() {
    let p = plan(NativeAgent::Claude, PolicyLevel::Unrestricted, false);
    assert_eq!(
        p.args,
        strs(&["--dangerously-skip-permissions", "--setting-sources", "user"])
    );
    assert!(
        !p.args.iter().any(|a| a == "--restricted"),
        "--restricted refuses the bypass"
    );
    assert!(!p.answers_permissions);
    assert!(p.own_tools.contains(&"Bash"));
}

// ----- Pi -----

#[test]
fn pi_none() {
    for confines in [false, true] {
        let p = plan(NativeAgent::Pi, PolicyLevel::None, confines);
        assert_eq!(
            p.args,
            strs(&["--no-tools", "--no-mcp"]),
            "confines_paths = {confines}"
        );
        assert!(!p.answers_permissions);
        assert!(p.own_tools.is_empty());
    }
}

#[test]
fn pi_read_only_without_path_confinement() {
    let p = plan(NativeAgent::Pi, PolicyLevel::ReadOnly, false);
    assert_eq!(p.args, strs(&["--no-tools", "--no-mcp"]));
    assert!(!p.answers_permissions);
    assert!(p.own_tools.is_empty());
}

/// The plan's table (user, after S1): with confinement, Pi gets its read tools under read-only.
#[test]
fn pi_read_only_with_path_confinement() {
    let p = plan(NativeAgent::Pi, PolicyLevel::ReadOnly, true);
    assert_eq!(p.args, strs(&["--tools", "read,grep,find,ls", "--no-mcp"]));
    assert!(!p.answers_permissions);
    assert_eq!(p.own_tools, vec!["read", "grep", "find", "ls"]);
    for write_tool in ["edit", "write", "bash"] {
        assert!(
            !p.own_tools.contains(&write_tool),
            "no {write_tool} under read-only"
        );
    }
}

#[test]
fn pi_all_without_path_confinement() {
    let p = plan(NativeAgent::Pi, PolicyLevel::All, false);
    assert_eq!(p.args, strs(&["--no-tools", "--no-mcp"]));
    assert!(!p.answers_permissions);
    assert!(p.own_tools.is_empty());
}

#[test]
fn pi_all_with_path_confinement() {
    let p = plan(NativeAgent::Pi, PolicyLevel::All, true);
    assert_eq!(
        p.args,
        strs(&["--tools", "read,edit,write,grep,find,ls", "--no-mcp"])
    );
    assert!(!p.answers_permissions);
    assert_eq!(p.own_tools, vec!["read", "edit", "write", "grep", "find", "ls"]);
    assert!(!p.own_tools.contains(&"bash"), "no shell under all");
}

#[test]
fn pi_unrestricted() {
    for confines in [false, true] {
        let p = plan(NativeAgent::Pi, PolicyLevel::Unrestricted, confines);
        assert!(p.args.is_empty(), "every tool, MCP allowed: {:?}", p.args);
        assert!(!p.answers_permissions);
        assert!(p.own_tools.contains(&"bash"));
    }
}

// ----- AGY (same launch under every policy; the policy decides the answers) -----

#[test]
fn agy_none() {
    assert_eq!(agy_answer_mode(PolicyLevel::None), AgyAnswerMode::RejectAll);
}

#[test]
fn agy_read_only() {
    assert_eq!(
        agy_answer_mode(PolicyLevel::ReadOnly),
        AgyAnswerMode::PolicyEngine
    );
}

#[test]
fn agy_all() {
    assert_eq!(agy_answer_mode(PolicyLevel::All), AgyAnswerMode::PolicyEngine);
}

#[test]
fn agy_unrestricted() {
    assert_eq!(
        agy_answer_mode(PolicyLevel::Unrestricted),
        AgyAnswerMode::AllowAll
    );
}
