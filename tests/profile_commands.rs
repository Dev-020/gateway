//! `gateway profile add|list|remove|rotate` through the binary, on temporary config files only.

use assert_cmd::Command;
use gateway::config::Config;
use std::path::Path;

const TOKEN_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TOKEN_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

const HEAD: &str = "# my gateway\n\n[gateway]\nmodel_name = \"orion\"\n\n";
const ONE: &str = "# the first client\n[profiles.one]\ntoken = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" # keep me\ntool_policy = \"read-only\"\nallowed_agents = [\"fake\", \"pi\"]\ndefault_agent = \"pi\"\nconversation_key = \"user-field\"\n\n[profiles.one.aliases]\nold-name = \"orion\"\n\n";
const TWO: &str = "# the second client\n[profiles.two]\ntoken = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n\n";
const TAIL: &str = "[agents.pi]\ntransport = \"pi-rpc\"\ncommand = \"pi\"\n\n# trailing comment\n";

fn config_text() -> String {
    format!("{HEAD}{ONE}{TWO}{TAIL}")
}

fn setup(text: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("gateway.toml");
    std::fs::write(&path, text).expect("write config");
    (dir, path)
}

fn run(path: &Path, args: &[&str]) -> (bool, String, String) {
    let mut full: Vec<&str> = args.to_vec();
    let p = path.to_str().expect("utf8 path");
    full.extend(["--config", p]);
    let out = Command::cargo_bin("gateway")
        .expect("gateway binary")
        .args(&full)
        .output()
        .expect("run gateway");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn show(path: &Path, name: &str) -> String {
    let (ok, out, _) = run(path, &["token", name, "--show"]);
    assert!(ok);
    out.trim().to_string()
}

fn no_temp_files(dir: &Path) {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("read dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert!(
        names == ["gateway.toml"] || names == ["gateway.toml", "gateway.toml.bak"],
        "stray files: {names:?}"
    );
}

fn assert_refused(args: &[&str], text: &str, needle: &str) {
    let (dir, path) = setup(text);
    let (ok, out, err) = run(&path, args);
    assert!(!ok, "{args:?} should fail");
    assert!(
        err.contains(needle),
        "stderr for {args:?} should contain '{needle}': {err}"
    );
    assert!(!out.contains(TOKEN_A) && !err.contains(TOKEN_A));
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
    no_temp_files(dir.path());
}

#[test]
fn add_with_defaults() {
    let (dir, path) = setup(&config_text());
    let (ok, out, err) = run(&path, &["profile", "add", "new"]);
    assert!(ok, "{err}");
    assert!(out.contains("Added profile 'new'. Get its token with: gateway token new"));
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    let cfg = Config::load_from_path(&path).expect("loads");
    let p = &cfg.profiles["new"];
    assert_eq!(p.token.expose_secret().len(), 64);
    assert_eq!(p.allowed_agents, vec!["fake".to_string()]);
    assert_eq!(p.tool_policy.as_str(), "none");
    let token = show(&path, "new");
    assert!(!out.contains(&token) && !err.contains(&token));
    no_temp_files(dir.path());
    let (ok, _, err) = run(&path, &["check"]);
    assert!(ok, "{err}");
}

#[test]
fn add_from_copies_everything_but_the_token() {
    let (_dir, path) = setup(&config_text());
    let (ok, _, err) = run(&path, &["profile", "add", "copy", "--from", "one"]);
    assert!(ok, "{err}");
    let cfg = Config::load_from_path(&path).expect("loads");
    let (one, copy) = (&cfg.profiles["one"], &cfg.profiles["copy"]);
    assert_eq!(one.tool_policy, copy.tool_policy);
    assert_eq!(one.allowed_agents, copy.allowed_agents);
    assert_eq!(one.default_agent, copy.default_agent);
    assert_eq!(one.conversation_key, copy.conversation_key);
    assert_eq!(one.aliases, copy.aliases);
    assert_ne!(one.token, copy.token);
    assert_ne!(copy.token.expose_secret(), TOKEN_A);
}

#[test]
fn add_flags_override_the_copy_and_each_flag_works() {
    let (_dir, path) = setup(&config_text());
    let ws = tempfile::tempdir().expect("ws");
    let ws2 = tempfile::tempdir().expect("ws2");
    let (ok, _, err) = run(
        &path,
        &[
            "profile",
            "add",
            "flags",
            "--from",
            "one",
            "--policy",
            "all",
            "--agents",
            "fake,pi",
            "--default-agent",
            "fake",
            "--workspace",
            ws.path().to_str().expect("utf8"),
            "--workspace",
            ws2.path().to_str().expect("utf8"),
            "--conversation-key",
            "header:x-conv",
        ],
    );
    assert!(ok, "{err}");
    let cfg = Config::load_from_path(&path).expect("loads");
    let p = &cfg.profiles["flags"];
    assert_eq!(p.tool_policy.as_str(), "all");
    assert_eq!(p.allowed_agents, vec!["fake".to_string(), "pi".to_string()]);
    assert_eq!(p.default_agent.as_deref(), Some("fake"));
    assert_eq!(p.workspace_dirs.len(), 2);
    assert_eq!(String::from(p.conversation_key.clone()), "header:x-conv");
    // Not given: the copy's aliases survive.
    assert_eq!(p.aliases, cfg.profiles["one"].aliases);

    let (out_list, ..) = (run(&path, &["profile", "list"]).1, ());
    assert!(out_list.contains("flags"));
}

#[test]
fn add_remove_rotate_keep_comments_tables_and_order() {
    let original = config_text();
    // add: the old text survives, with only the new table inserted before the trailing comment.
    let (_d, path) = setup(&original);
    let (ok, ..) = run(&path, &["profile", "add", "new"]);
    assert!(ok);
    let after = std::fs::read_to_string(&path).expect("read");
    let (before_tail, tail) = original.split_at(original.find("[agents.pi]").expect("tail"));
    assert!(after.starts_with(before_tail), "{after}");
    assert!(after.ends_with(tail), "{after}");

    // remove: the other profile's text is unchanged byte for byte.
    let (ok, ..) = run(&path, &["profile", "remove", "new"]);
    assert!(ok);
    let removed = std::fs::read_to_string(&path).expect("read");
    assert!(removed.starts_with(before_tail) && removed.ends_with(tail));
    let (ok, ..) = run(&path, &["profile", "remove", "two"]);
    assert!(ok);
    let removed = std::fs::read_to_string(&path).expect("read");
    assert_eq!(removed, format!("{HEAD}{ONE}{TAIL}"));

    // rotate: only the token line of that profile changes.
    let (_d2, path2) = setup(&original);
    let (ok, ..) = run(&path2, &["profile", "rotate", "one"]);
    assert!(ok);
    let rotated = std::fs::read_to_string(&path2).expect("read");
    assert!(rotated.contains("# keep me"));
    assert!(!rotated.contains(TOKEN_A));
    assert_eq!(rotated.replace(show(&path2, "one").as_str(), TOKEN_A), original);
}

#[test]
fn rotated_and_new_tokens_are_never_printed() {
    let (_d, path) = setup(&config_text());
    let (ok, out, err) = run(&path, &["profile", "rotate", "two"]);
    assert!(ok, "{err}");
    assert!(out.contains(
        "Rotated the token for 'two'. Clients using the old token will get 401 once serve restarts."
    ));
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    let tok = show(&path, "two");
    assert_eq!(tok.len(), 64);
    assert_ne!(tok, TOKEN_B);
    assert!(!out.contains(&tok) && !err.contains(&tok));
    assert_eq!(show(&path, "one"), TOKEN_A, "other tokens unchanged");
}

#[test]
fn remove_works_and_refuses_the_last_profile() {
    let (_d, path) = setup(&config_text());
    let (ok, out, _) = run(&path, &["profile", "remove", "two"]);
    assert!(ok);
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    let cfg = Config::load_from_path(&path).expect("loads");
    assert_eq!(cfg.profiles.len(), 1);
    let before = std::fs::read_to_string(&path).expect("read");
    let (ok, _, err) = run(&path, &["profile", "remove", "one"]);
    assert!(!ok);
    assert!(err.contains("last profile"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before);
}

#[test]
fn every_refusal_leaves_the_file_untouched_and_no_temp_file() {
    let text = config_text();
    assert_refused(&["profile", "add", "one"], &text, "already exists");
    assert_refused(&["profile", "add", "Bad Name"], &text, "not valid");
    assert_refused(&["profile", "add", "_x"], &text, "not valid");
    assert_refused(&["profile", "add", &"a".repeat(33)], &text, "not valid");
    assert_refused(&["profile", "add", "x", "--from", "ghost"], &text, "ghost");
    assert_refused(&["profile", "remove", "ghost"], &text, "not found");
    assert_refused(&["profile", "rotate", "ghost"], &text, "not found");
    // Values the real loader rejects.
    assert_refused(
        &["profile", "add", "x", "--agents", "nosuchagent"],
        &text,
        "nosuchagent",
    );
    assert_refused(
        &["profile", "add", "x", "--default-agent", "pi"],
        &text,
        "default_agent",
    );
    assert_refused(
        &["profile", "add", "x", "--conversation-key", "bogus"],
        &text,
        "conversation_key",
    );
    assert_refused(
        &["profile", "add", "x", "--workspace", "Z:/definitely/not/here/015"],
        &text,
        "workspace",
    );
    assert_refused(
        &["profile", "add", "x", "--policy", "everything"],
        &text,
        "everything",
    );
}

#[test]
fn a_broken_file_does_not_leak_its_token_in_the_error() {
    let text = "[profiles.one]\ntoken = \"SECRETSECRETSECRETSECRETSECRETSECRETSECRET\n";
    let (dir, path) = setup(text);
    let (ok, out, err) = run(&path, &["profile", "add", "x"]);
    assert!(!ok);
    assert!(
        !out.contains("SECRETSECRET") && !err.contains("SECRETSECRET"),
        "{err}"
    );
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
    no_temp_files(dir.path());
}

#[test]
fn list_shows_the_fields_and_no_token() {
    let (_d, path) = setup(&config_text());
    let (ok, out, err) = run(&path, &["profile", "list"]);
    assert!(ok, "{err}");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2, "{out}");
    let one = lines.iter().find(|l| l.starts_with("one")).expect("one");
    for part in [
        "tool_policy=read-only",
        "allowed_agents=fake,pi",
        "default_agent=pi",
        "conversation_key=user-field",
        "workspace_dirs=0",
    ] {
        assert!(one.contains(part), "{one}");
    }
    let two = lines.iter().find(|l| l.starts_with("two")).expect("two");
    assert!(two.contains("default_agent=-"), "{two}");
    assert!(!out.contains(TOKEN_A) && !out.contains(TOKEN_B));
    assert!(!err.contains(TOKEN_A) && !err.contains(TOKEN_B));
}

#[test]
fn a_missing_config_points_to_init() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("gateway.toml");
    for args in [
        vec!["profile", "add", "x"],
        vec!["profile", "remove", "x"],
        vec!["profile", "rotate", "x"],
        vec!["profile", "list"],
    ] {
        let (ok, _, err) = run(&path, &args);
        assert!(!ok);
        assert!(err.contains("gateway init"), "{args:?}: {err}");
    }
    assert!(!path.exists());
    no_temp_files_empty(dir.path());
}

fn no_temp_files_empty(dir: &Path) {
    assert_eq!(std::fs::read_dir(dir).expect("read dir").count(), 0);
}

#[test]
fn edited_init_file_still_checks() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("gateway.toml");
    let (ok, ..) = run(&path, &["init"]);
    assert!(ok);
    assert!(run(&path, &["profile", "add", "extra", "--from", "zephium"]).0);
    assert!(run(&path, &["profile", "rotate", "cli"]).0);
    assert!(run(&path, &["profile", "remove", "extra"]).0);
    let (ok, _, err) = run(&path, &["check"]);
    assert!(ok, "{err}");
    let cfg = Config::load_from_path(&path).expect("loads");
    assert_eq!(cfg.profiles.len(), 2);
}

fn crlf(s: &str) -> String {
    s.replace("\r\n", "\n").replace('\n', "\r\n")
}

fn no_lone_lf(s: &str) -> bool {
    !s.replace("\r\n", "").contains('\n')
}

#[test]
fn crlf_files_stay_crlf_and_untouched_parts_are_byte_identical() {
    let original = crlf(&config_text());
    let (_d, path) = setup(&original);
    let (before_tail, tail) = original.split_at(original.find("[agents.pi]").expect("tail"));

    assert!(run(&path, &["profile", "add", "new"]).0);
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(no_lone_lf(&after), "{after:?}");
    assert!(
        after.starts_with(before_tail) && after.ends_with(tail),
        "{after:?}"
    );

    assert!(run(&path, &["profile", "remove", "new"]).0);
    assert!(run(&path, &["profile", "remove", "two"]).0);
    let removed = std::fs::read_to_string(&path).expect("read");
    assert!(no_lone_lf(&removed));
    assert_eq!(removed, crlf(&format!("{HEAD}{ONE}{TAIL}")));

    let (_d2, path2) = setup(&original);
    assert!(run(&path2, &["profile", "rotate", "one"]).0);
    let rotated = std::fs::read_to_string(&path2).expect("read");
    assert!(no_lone_lf(&rotated));
    assert_eq!(rotated.replace(show(&path2, "one").as_str(), TOKEN_A), original);
}

#[test]
fn a_utf8_bom_is_kept() {
    let original = format!("\u{feff}{}", config_text());
    for args in [
        vec!["profile", "add", "new"],
        vec!["profile", "rotate", "one"],
        vec!["profile", "remove", "two"],
    ] {
        let (_d, path) = setup(&original);
        let (ok, _, err) = run(&path, &args);
        assert!(ok, "{args:?}: {err}");
        let bytes = std::fs::read(&path).expect("read");
        assert_eq!(&bytes[..3], &[0xEF, 0xBB, 0xBF], "{args:?}");
        assert_ne!(&bytes[3..6], &[0xEF, 0xBB, 0xBF], "BOM must not be doubled");
        assert!(Config::load_from_path(&path).is_ok());
    }
}

#[test]
fn remove_keeps_file_comments_and_drops_the_profiles_own() {
    // Next item is another table.
    let text = format!("{HEAD}# ===== client profiles =====\n\n{ONE}{TWO}{TAIL}");
    let (_d, path) = setup(&text);
    assert!(run(&path, &["profile", "remove", "one"]).0);
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(after.contains("# ===== client profiles ====="), "{after}");
    assert!(!after.contains("the first client"), "{after}");
    assert!(after.contains("# the second client\n[profiles.two]"), "{after}");
    assert!(after.contains("# trailing comment"));
    assert!(Config::load_from_path(&path).is_ok());

    // No table after it: the comment goes to the end of the file.
    let text = format!(
        "{HEAD}{ONE}# ===== more =====\n\n# the second client\n[profiles.two]\ntoken = \"{TOKEN_B}\"\n"
    );
    let (_d2, path2) = setup(&text);
    assert!(run(&path2, &["profile", "remove", "two"]).0);
    let after = std::fs::read_to_string(&path2).expect("read");
    assert!(after.contains("# ===== more ====="), "{after}");
    assert!(
        !after.contains("the second client") && !after.contains("profiles.two"),
        "{after}"
    );
    assert!(after.trim_end().ends_with("# ===== more ====="), "{after}");
    assert!(Config::load_from_path(&path2).is_ok());
}

#[test]
fn add_refuses_a_workspace_that_overlaps_the_config_folder() {
    let (dir, path) = setup(&config_text());
    let folder = dir.path().to_str().expect("utf8").to_string();
    let (ok, _, err) = run(&path, &["profile", "add", "x", "--workspace", &folder]);
    assert!(!ok);
    assert!(err.contains("workspace"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), config_text());
    no_temp_files(dir.path());
}

/// A read-only config makes the final rename fail ("Access is denied" on Windows); the temp file
/// must not be left behind and the config must be unchanged.
#[cfg(windows)]
#[allow(clippy::permissions_set_readonly_false)] // Windows only: clearing the flag is safe
#[test]
fn a_failed_rename_leaves_the_file_unchanged_and_no_temp_file() {
    let text = config_text();
    let (dir, path) = setup(&text);
    let mut perms = std::fs::metadata(&path).expect("meta").permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(&path, perms.clone()).expect("read-only");
    let (ok, out, err) = run(&path, &["profile", "add", "x"]);
    perms.set_readonly(false);
    std::fs::set_permissions(&path, perms).expect("writable again");
    assert!(!ok, "the rename should have failed");
    assert!(err.contains("cannot write"), "{err}");
    assert!(!out.contains("Added"));
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
    no_temp_files(dir.path());
}
