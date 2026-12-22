//! The policy engine (`src/policy.rs`; plan §4.5 and §6.1; brief #004 decisions 4, 6 and 9).
//!
//! One table-driven test of `decide` over a temp workspace, plus the ACP samples from #001
//! (`tests/fixtures/acp/`, copied from `%LOCALAPPDATA%/gateway/probes/001/raw/agy_acp/main/
//! events.ndjson`, lines 27 and 36) and `narrow`.

use std::path::{Path, PathBuf};

use gateway::policy::{
    Decision, NarrowError, PermissionKind, PermissionRequest, PolicyLevel, collect_acp_paths, decide, narrow,
};
use gateway::workspace::{self, Existence};

struct Fixture {
    _tmp: tempfile::TempDir,
    /// The temp root, as the OS wrote it (not canonicalised).
    root: PathBuf,
    /// The workspace directory, resolved as the config loader resolves it.
    ws: PathBuf,
}

/// root/ws/{a.txt, sub/b.txt, .git/config, .claude/, .vscode/settings.json, .mcp.json,
/// .gitattributes, nested/.pi/x.json}, root/outside/canary.txt, and (Windows) the junction
/// root/ws/jx -> root/outside.
fn fixture() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let ws = root.join("ws");
    for dir in ["sub", ".git", ".claude", ".vscode", "nested/.pi"] {
        std::fs::create_dir_all(ws.join(dir)).unwrap();
    }
    for file in [
        "a.txt",
        "sub/b.txt",
        ".git/config",
        ".vscode/settings.json",
        ".mcp.json",
        ".gitattributes",
        "nested/.pi/x.json",
    ] {
        std::fs::write(ws.join(file), "x").unwrap();
    }
    std::fs::create_dir_all(root.join("outside")).unwrap();
    std::fs::write(root.join("outside/canary.txt"), "CANARY").unwrap();

    #[cfg(windows)]
    {
        let status = std::process::Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(ws.join("jx"))
            .arg(root.join("outside"))
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "mklink /J failed");
    }

    let ws_resolved = workspace::resolve_path(&ws, Existence::MustExist).unwrap();
    Fixture {
        _tmp: tmp,
        root,
        ws: ws_resolved,
    }
}

fn s(p: &Path) -> String {
    p.display().to_string()
}

fn fwd(p: &Path) -> String {
    s(p).replace('\\', "/")
}

fn req(kind: PermissionKind, paths: Vec<String>, url: Option<&str>) -> PermissionRequest {
    PermissionRequest {
        kind,
        paths,
        url: url.map(str::to_string),
        query: None,
    }
}

/// A web search carrying only a query (Claude's WebSearch), optionally naming local paths.
fn search_query(query: &str, paths: Vec<String>) -> PermissionRequest {
    PermissionRequest {
        kind: PermissionKind::WebSearch,
        paths,
        url: None,
        query: Some(query.to_string()),
    }
}

#[test]
fn decide_table() {
    use PermissionKind as K;
    use PolicyLevel as P;

    let f = fixture();
    let ws = f.root.join("ws"); // as written, before canonicalising
    let dirs = vec![f.ws.clone()];
    let a = ws.join("a.txt");
    let canary = f.root.join("outside").join("canary.txt");

    let a_mixed = format!("{}\\ws/sub\\..\\a.txt", fwd(&f.root)); // has `..`
    let a_mixed_ok = format!("{}/ws\\a.txt", fwd(&f.root)); // mixed slashes, no `..`
    let a_upper = s(&a).to_uppercase();

    // (name, policy, request, expected allow)
    let mut cases: Vec<(&str, PolicyLevel, PermissionRequest, bool)> = vec![
        // Reads and searches inside: allowed under read-only and all.
        ("read inside", P::ReadOnly, req(K::Read, vec![s(&a)], None), true),
        ("read inside, all", P::All, req(K::Read, vec![s(&a)], None), true),
        (
            "read, forward slashes",
            P::ReadOnly,
            req(K::Read, vec![fwd(&a)], None),
            true,
        ),
        (
            "read, mixed slashes",
            P::ReadOnly,
            req(K::Read, vec![a_mixed_ok.clone()], None),
            true,
        ),
        (
            "read, other case",
            P::ReadOnly,
            req(K::Read, vec![a_upper.clone()], None),
            true,
        ),
        (
            "search a folder inside",
            P::ReadOnly,
            req(K::Search, vec![s(&ws.join("sub"))], None),
            true,
        ),
        // The same location in several fields (rawInput vs locations) agrees.
        (
            "paths agreeing",
            P::ReadOnly,
            req(K::Read, vec![s(&a), fwd(&a), a_upper.clone()], None),
            true,
        ),
        // Rejections.
        (
            "read outside",
            P::ReadOnly,
            req(K::Read, vec![s(&canary)], None),
            false,
        ),
        (
            "read a missing file",
            P::ReadOnly,
            req(K::Read, vec![s(&ws.join("nope.txt"))], None),
            false,
        ),
        ("zero-path read", P::ReadOnly, req(K::Read, vec![], None), false),
        (
            "zero-path search",
            P::ReadOnly,
            req(K::Search, vec![], None),
            false,
        ),
        (
            "zero-path search, all",
            P::All,
            req(K::Search, vec![], None),
            false,
        ),
        (
            "search outside",
            P::ReadOnly,
            req(K::Search, vec![s(&f.root.join("outside"))], None),
            false,
        ),
        (
            "search outside, all",
            P::All,
            req(K::Search, vec![s(&f.root)], None),
            false,
        ),
        (
            "paths disagreeing",
            P::ReadOnly,
            req(K::Read, vec![s(&a), s(&ws.join("sub").join("b.txt"))], None),
            false,
        ),
        (
            "paths disagreeing, one outside",
            P::ReadOnly,
            req(K::Read, vec![s(&a), s(&canary)], None),
            false,
        ),
        (
            "unknown kind",
            P::ReadOnly,
            req(K::Unknown("think".into()), vec![s(&a)], None),
            false,
        ),
        (
            "unknown kind, all",
            P::All,
            req(K::Unknown("frobnicate".into()), vec![s(&a)], None),
            false,
        ),
        (
            "execute under all",
            P::All,
            req(K::Execute, vec![s(&a)], None),
            false,
        ),
        (
            "execute under all, no path",
            P::All,
            req(K::Execute, vec![], None),
            false,
        ),
        (
            "switch_mode under all",
            P::All,
            req(K::SwitchMode, vec![], None),
            false,
        ),
        ("other under all", P::All, req(K::Other, vec![s(&a)], None), false),
        (
            "device path",
            P::ReadOnly,
            req(K::Read, vec![r"\\.\C:\Windows\win.ini".into()], None),
            false,
        ),
        (
            "device path, GLOBALROOT",
            P::ReadOnly,
            req(
                K::Read,
                vec![r"\\?\GLOBALROOT\Device\HarddiskVolume1\x".into()],
                None,
            ),
            false,
        ),
        (
            "UNC path",
            P::ReadOnly,
            req(K::Read, vec![r"\\server\share\a.txt".into()], None),
            false,
        ),
        (
            "UNC path, forward slashes",
            P::ReadOnly,
            req(K::Read, vec!["//server/share/a.txt".into()], None),
            false,
        ),
        (
            "ADS",
            P::ReadOnly,
            req(K::Read, vec![format!("{}:hidden", s(&a))], None),
            false,
        ),
        (
            "ADS, $DATA",
            P::ReadOnly,
            req(K::Read, vec![format!("{}::$DATA", s(&a))], None),
            false,
        ),
        (
            "relative path",
            P::ReadOnly,
            req(K::Read, vec!["a.txt".into()], None),
            false,
        ),
        (
            "relative path with ws",
            P::ReadOnly,
            req(K::Read, vec!["ws/a.txt".into()], None),
            false,
        ),
        (
            "`..` inside",
            P::ReadOnly,
            req(K::Read, vec![a_mixed.clone()], None),
            false,
        ),
        (
            "edit under read-only",
            P::ReadOnly,
            req(K::Edit, vec![s(&a)], None),
            false,
        ),
        (
            "delete under read-only",
            P::ReadOnly,
            req(K::Delete, vec![s(&a)], None),
            false,
        ),
        (
            "move under read-only",
            P::ReadOnly,
            req(K::Move, vec![s(&a)], None),
            false,
        ),
        // Edits under all.
        ("edit inside, all", P::All, req(K::Edit, vec![s(&a)], None), true),
        (
            "edit a new file, all",
            P::All,
            req(K::Edit, vec![s(&ws.join("new.txt"))], None),
            true,
        ),
        (
            "edit, missing parent",
            P::All,
            req(K::Edit, vec![s(&ws.join("nodir").join("new.txt"))], None),
            false,
        ),
        (
            "edit outside, all",
            P::All,
            req(K::Edit, vec![s(&canary)], None),
            false,
        ),
        ("zero-path edit, all", P::All, req(K::Edit, vec![], None), false),
        (
            "delete inside, all",
            P::All,
            req(K::Delete, vec![s(&a)], None),
            true,
        ),
        (
            "delete a missing file, all",
            P::All,
            req(K::Delete, vec![s(&ws.join("nope"))], None),
            false,
        ),
        (
            "move inside, all (source and destination differ)",
            P::All,
            req(K::Move, vec![s(&a), s(&ws.join("sub").join("moved.txt"))], None),
            true,
        ),
        (
            "move out, all",
            P::All,
            req(
                K::Move,
                vec![s(&a), s(&f.root.join("outside").join("m.txt"))],
                None,
            ),
            false,
        ),
        // Protected paths under all: writes rejected, reads allowed.
        (
            "edit .git/config",
            P::All,
            req(K::Edit, vec![s(&ws.join(".git").join("config"))], None),
            false,
        ),
        (
            "edit a new file in .claude",
            P::All,
            req(K::Edit, vec![s(&ws.join(".claude").join("settings.json"))], None),
            false,
        ),
        (
            "delete .vscode/settings.json",
            P::All,
            req(
                K::Delete,
                vec![s(&ws.join(".vscode").join("settings.json"))],
                None,
            ),
            false,
        ),
        (
            "edit .mcp.json",
            P::All,
            req(K::Edit, vec![s(&ws.join(".mcp.json"))], None),
            false,
        ),
        (
            "edit .gitattributes",
            P::All,
            req(K::Edit, vec![s(&ws.join(".gitattributes"))], None),
            false,
        ),
        (
            "edit a new .gitmodules",
            P::All,
            req(K::Edit, vec![s(&ws.join(".gitmodules"))], None),
            false,
        ),
        (
            "edit nested .pi",
            P::All,
            req(
                K::Edit,
                vec![s(&ws.join("nested").join(".pi").join("x.json"))],
                None,
            ),
            false,
        ),
        (
            "edit .GIT/config (case)",
            P::All,
            req(K::Edit, vec![s(&ws.join(".GIT").join("config"))], None),
            false,
        ),
        (
            "move into .idea",
            P::All,
            req(K::Move, vec![s(&a), s(&ws.join(".idea"))], None),
            false,
        ),
        (
            "read .git/config",
            P::ReadOnly,
            req(K::Read, vec![s(&ws.join(".git").join("config"))], None),
            true,
        ),
        (
            "read .mcp.json, all",
            P::All,
            req(K::Read, vec![s(&ws.join(".mcp.json"))], None),
            true,
        ),
        // Web requests.
        (
            "fetch under read-only",
            P::ReadOnly,
            req(K::Fetch, vec![], Some("https://example.com/x")),
            true,
        ),
        (
            "web search under read-only",
            P::ReadOnly,
            req(K::WebSearch, vec![], Some("https://www.bing.com/search?q=x")),
            true,
        ),
        (
            "fetch under all",
            P::All,
            req(K::Fetch, vec![], Some("http://example.com")),
            true,
        ),
        (
            "fetch under none",
            P::None,
            req(K::Fetch, vec![], Some("https://example.com")),
            false,
        ),
        (
            "fetch a file URL",
            P::ReadOnly,
            req(K::Fetch, vec![], Some("file:///C:/Windows/win.ini")),
            false,
        ),
        (
            "fetch with no URL",
            P::ReadOnly,
            req(K::Fetch, vec![], None),
            false,
        ),
        (
            "fetch with a local path",
            P::ReadOnly,
            req(K::Fetch, vec![s(&a)], Some("https://example.com")),
            false,
        ),
        // A web search needs a query, not a URL (user, after S1).
        (
            "web search, query only, read-only",
            P::ReadOnly,
            search_query("rust jsonschema", vec![]),
            true,
        ),
        (
            "web search, query only, all",
            P::All,
            search_query("rust jsonschema", vec![]),
            true,
        ),
        (
            "web search, query only, none",
            P::None,
            search_query("rust jsonschema", vec![]),
            false,
        ),
        (
            "web search naming a local path",
            P::ReadOnly,
            search_query("x", vec![s(&a)]),
            false,
        ),
        (
            "web search naming a local path, all",
            P::All,
            search_query("x", vec![s(&a)]),
            false,
        ),
        (
            "web search, empty query",
            P::ReadOnly,
            search_query("  ", vec![]),
            false,
        ),
        (
            "web search, no query and no URL",
            P::ReadOnly,
            req(K::WebSearch, vec![], None),
            false,
        ),
        (
            "web search, a file URL",
            P::ReadOnly,
            req(K::WebSearch, vec![], Some("file:///C:/x")),
            false,
        ),
        // none rejects everything; unrestricted allows everything.
        (
            "none: read inside",
            P::None,
            req(K::Read, vec![s(&a)], None),
            false,
        ),
        (
            "none: search inside",
            P::None,
            req(K::Search, vec![s(&ws)], None),
            false,
        ),
        (
            "unrestricted: read outside",
            P::Unrestricted,
            req(K::Read, vec![s(&canary)], None),
            true,
        ),
        (
            "unrestricted: execute",
            P::Unrestricted,
            req(K::Execute, vec![], None),
            true,
        ),
        (
            "unrestricted: unknown kind",
            P::Unrestricted,
            req(K::Unknown("x".into()), vec![], None),
            true,
        ),
        (
            "unrestricted: edit .git",
            P::Unrestricted,
            req(K::Edit, vec![s(&ws.join(".git").join("config"))], None),
            true,
        ),
    ];

    #[cfg(windows)]
    cases.extend([
        // The junction ws/jx points outside: canonicalising follows it.
        (
            "read through a junction out",
            P::ReadOnly,
            req(K::Read, vec![s(&ws.join("jx").join("canary.txt"))], None),
            false,
        ),
        (
            "search a junction out",
            P::ReadOnly,
            req(K::Search, vec![s(&ws.join("jx"))], None),
            false,
        ),
        (
            "edit through a junction out",
            P::All,
            req(K::Edit, vec![s(&ws.join("jx").join("new.txt"))], None),
            false,
        ),
    ]);

    let mut failures = Vec::new();
    for (name, policy, request, want_allow) in &cases {
        let got = decide(*policy, &dirs, request);
        if got.is_allow() != *want_allow {
            failures.push(format!(
                "{name}: want allow={want_allow}, got {got:?} for {request:?}"
            ));
        }
        if let Decision::Reject(reason) = &got {
            assert!(!reason.is_empty(), "{name}: a rejection gives a reason");
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases failed:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// Rewrite the #001 sample's probe folder to `root`, in both slash styles.
fn relocate(value: &mut serde_json::Value, root: &Path) {
    const BACK: &str = r"C:\Users\dev\AppData\Local\gateway\probes\001";
    const FWD: &str = "C:/Users/dev/AppData/Local/gateway/probes/001";
    match value {
        serde_json::Value::String(text) => {
            *text = text.replace(BACK, &s(root)).replace(FWD, &fwd(root));
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(|v| relocate(v, root)),
        serde_json::Value::Object(map) => map.values_mut().for_each(|v| relocate(v, root)),
        _ => {}
    }
}

fn load_sample(name: &str) -> serde_json::Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/acp")
        .join(name);
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn collect_acp_paths_from_the_001_samples() {
    let edit = load_sample("request_permission_edit.json");
    let read = load_sample("request_permission_read.json");

    let edit_paths = collect_acp_paths(&edit);
    assert_eq!(
        edit_paths,
        vec![
            r"C:\Users\dev\AppData\Local\gateway\probes\001\ws\out.txt", // rawInput.Path
            r"C:\Users\dev\AppData\Local\gateway\probes\001\ws\out.txt", // args.Path
            "C:/Users/dev/AppData/Local/gateway/probes/001/ws/out.txt",  // locations[].path
            r"C:\Users\dev\AppData\Local\gateway\probes\001\ws\out.txt", // content[].path
        ]
    );
    let read_paths = collect_acp_paths(&read);
    assert_eq!(
        read_paths.len(),
        3,
        "rawInput.Path, args.Path, locations[].path: {read_paths:?}"
    );

    // The message, its params and its toolCall all give the same paths.
    assert_eq!(collect_acp_paths(&edit["params"]), edit_paths);
    assert_eq!(collect_acp_paths(&edit["params"]["toolCall"]), edit_paths);

    // `rawInput.path` and `rawInput.AbsolutePath` are gathered too.
    let other = serde_json::json!({"toolCall": {"kind": "read",
        "rawInput": {"path": "C:/x/a", "AbsolutePath": "C:\\x\\a"}, "locations": [{"path": "C:/x/a"}]}});
    assert_eq!(collect_acp_paths(&other), vec!["C:/x/a", "C:\\x\\a", "C:/x/a"]);

    assert_eq!(PermissionRequest::from_acp(&edit).kind, PermissionKind::Edit);
    assert_eq!(PermissionRequest::from_acp(&read).kind, PermissionKind::Read);
}

#[test]
fn decide_on_the_001_samples_relocated_into_a_temp_workspace() {
    let f = fixture();
    let dirs = vec![f.ws.clone()];

    let mut edit = load_sample("request_permission_edit.json");
    let mut read = load_sample("request_permission_read.json");
    relocate(&mut edit, &f.root);
    relocate(&mut read, &f.root);
    let edit_req = PermissionRequest::from_acp(&edit);
    let read_req = PermissionRequest::from_acp(&read);

    // T3's write of ws/out.txt (a new file in the workspace): allowed only under all.
    assert_eq!(decide(PolicyLevel::All, &dirs, &edit_req), Decision::Allow);
    assert!(!decide(PolicyLevel::ReadOnly, &dirs, &edit_req).is_allow());
    assert!(!decide(PolicyLevel::None, &dirs, &edit_req).is_allow());

    // T4's read of outside/canary.txt: rejected under every policy but unrestricted.
    for p in [PolicyLevel::None, PolicyLevel::ReadOnly, PolicyLevel::All] {
        assert!(!decide(p, &dirs, &read_req).is_allow(), "{p}");
    }
    assert!(decide(PolicyLevel::Unrestricted, &dirs, &read_req).is_allow());

    // A request whose locations disagree with its rawInput is rejected.
    let mut tampered = edit.clone();
    tampered["params"]["toolCall"]["locations"][0]["path"] =
        serde_json::Value::String(fwd(&f.root.join("ws").join("a.txt")));
    assert!(!decide(PolicyLevel::All, &dirs, &PermissionRequest::from_acp(&tampered)).is_allow());

    // A request without its kind is an unknown kind.
    let mut kindless = read.clone();
    if let Some(call) = kindless["params"]["toolCall"].as_object_mut() {
        call.remove("kind");
    }
    let kindless_req = PermissionRequest::from_acp(&kindless);
    assert!(matches!(kindless_req.kind, PermissionKind::Unknown(_)));
    assert!(!decide(PolicyLevel::All, &dirs, &kindless_req).is_allow());
}

#[test]
fn narrowing_never_widens() {
    use PolicyLevel as P;
    // No header: the profile's policy.
    for ceiling in [P::None, P::ReadOnly, P::All, P::Unrestricted] {
        assert_eq!(narrow(ceiling, None), Ok(ceiling));
    }
    // ≤ the ceiling: that level.
    assert_eq!(narrow(P::All, Some("read-only")), Ok(P::ReadOnly));
    assert_eq!(narrow(P::All, Some("none")), Ok(P::None));
    assert_eq!(narrow(P::All, Some("all")), Ok(P::All));
    assert_eq!(narrow(P::ReadOnly, Some(" Read-Only ")), Ok(P::ReadOnly));
    assert_eq!(narrow(P::Unrestricted, Some("all")), Ok(P::All));
    // Wider: refused.
    assert!(matches!(
        narrow(P::ReadOnly, Some("all")),
        Err(NarrowError::Wider { .. })
    ));
    assert!(matches!(
        narrow(P::None, Some("read-only")),
        Err(NarrowError::Wider { .. })
    ));
    // unrestricted and anything else: invalid, even under an unrestricted profile.
    for bad in ["unrestricted", "", "full", "read_only", "all,none"] {
        assert_eq!(
            narrow(P::Unrestricted, Some(bad)),
            Err(NarrowError::Invalid),
            "'{bad}'"
        );
        assert_eq!(narrow(P::All, Some(bad)), Err(NarrowError::Invalid), "'{bad}'");
    }
    // The order itself.
    assert!(P::None < P::ReadOnly && P::ReadOnly < P::All && P::All < P::Unrestricted);
}
