//! Static checks on the repository's own sources and tests (G11 and G12 of the second P2 review).
//!
//! Why static: a `TempDir` dropped early leaves no failing assertion in the test that dropped it;
//! the gateway just re-creates `<tmp>/.tmpXXXX/work/<id>/` after the folder is gone. And a
//! `default_data_dir()` fallback only does harm in the test that happens to call it. Both are
//! therefore checked by reading the files.

use std::fs;
use std::path::{Path, PathBuf};

fn repo_file(rel: &str) -> String {
    let p: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join(rel);
    fs::read_to_string(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()))
}

fn test_files() -> Vec<(String, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut out = Vec::new();
    for entry in fs::read_dir(&dir).expect("tests dir") {
        let path = entry.expect("entry").path();
        if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_string();
            out.push((name, fs::read_to_string(&path).expect("read test file")));
        }
    }
    out.sort();
    out
}

/// G11: nothing takes `.path()` of a `TempDir` it drops in the same expression.
#[test]
fn g11_no_test_drops_its_tempdir_in_the_same_expression() {
    let mut hits = Vec::new();
    for (name, src) in test_files() {
        if name == "hygiene.rs" {
            continue;
        }
        for (n, line) in src.lines().enumerate() {
            let compact: String = line.split_whitespace().collect();
            let drops = ["tempdir().unwrap().path()", "TempDir::new().unwrap().path()"]
                .iter()
                .any(|p| compact.contains(p))
                || (compact.contains("tempdir().expect(") && compact.contains(").path()"));
            if drops {
                hits.push(format!("tests/{name}:{}", n + 1));
            }
        }
    }
    assert!(
        hits.is_empty(),
        "a TempDir is dropped while its path is still used: {}",
        hits.join(", ")
    );
}

/// G11: the helpers that start a server over a temp data folder keep the `TempDir` itself
/// (returned from the helper, or stored next to the server's shutdown handle).
#[test]
fn g11_server_helpers_keep_their_tempdir_alive() {
    let mut missing = Vec::new();
    for (name, src) in test_files() {
        if ["ask.rs", "openai.rs", "chat.rs", "policy_header.rs"].contains(&name.as_str())
            && !src.contains("TempDir")
            && !src.contains("ServerGuard")
        {
            missing.push(format!("tests/{name}"));
        }
    }
    assert!(
        missing.is_empty(),
        "these helpers never name a TempDir or a ServerGuard (which owns it), so it is dropped when the helper returns: {}",
        missing.join(", ")
    );
}

/// G12: only `serve` and the CLI resolve the default data folder.
#[test]
fn g12_no_default_data_dir_fallback_in_the_library() {
    let mut hits = Vec::new();
    for rel in ["src/conversations.rs", "src/api/mod.rs"] {
        for (n, line) in repo_file(rel).lines().enumerate() {
            if line.contains("default_data_dir") {
                hits.push(format!("{rel}:{}", n + 1));
            }
        }
    }
    assert!(
        hits.is_empty(),
        "default_data_dir() fallbacks remain at {}",
        hits.join(", ")
    );
}
