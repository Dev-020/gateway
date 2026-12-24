//! `gateway profile show` and `gateway profile set`, plus backup and race-check behaviour.

use assert_cmd::Command;
use gateway::config::Config;
use std::path::{Path, PathBuf};

const TOKEN_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TOKEN_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn fixture_config() -> String {
    "\
# header comment\n\
[gateway]\n\
model_name = \"orion\"\n\
\n\
# client one\n\
[profiles.one]\n\
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" # keep token comment\n\
tool_policy = \"read-only\" # keep policy comment\n\
allowed_agents = [\"fake\", \"pi\"]\n\
default_agent = \"pi\"\n\
conversation_key = \"user-field\"\n\
\n\
[profiles.one.aliases]\n\
\"old.alias\" = \"orion\"\n\
\n\
# client two\n\
[profiles.two]\n\
token = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n\
\n\
[agents.pi]\n\
transport = \"pi-rpc\"\n\
command = \"pi\"\n\
\n\
[agents.agy]\n\
command = \"agy\"\n\
transport = \"agy-acp\"\n\
\n\
[models.mistral]\n\
base_url = \"https://api.mistral.ai/v1\"\n\
keys = [\"env:MISTRAL_KEY\"]\n\
\n\
[models.openrouter]\n\
base_url = \"https://openrouter.ai/api/v1\"\n\
keys = [\"env:OPENROUTER_KEY\"]\n\
\n\
[subscriptions.anthropic]\n\
type = \"anthropic\"\n\
\n\
[chains.free]\n\
models = [\"openrouter/openrouter/free\", \"mistral/ministral-8b-latest\", \"anthropic/claude-sonnet-5-5\"]\n\
cooldown_seconds = 60\n\
\n\
# trailing comment\n"
        .to_string()
}

fn setup(text: &str) -> (tempfile::TempDir, PathBuf) {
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
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        !stdout.contains(TOKEN_A) && !stderr.contains(TOKEN_A),
        "leaked TOKEN_A"
    );
    assert!(
        !stdout.contains(TOKEN_B) && !stderr.contains(TOKEN_B),
        "leaked TOKEN_B"
    );
    (out.status.success(), stdout, stderr)
}

fn crlf(s: &str) -> String {
    s.replace("\r\n", "\n").replace('\n', "\r\n")
}

fn no_lone_lf(s: &str) -> bool {
    !s.replace("\r\n", "").contains('\n')
}

#[test]
fn show_prints_fields_without_token_and_rejects_missing() {
    let (_dir, path) = setup(&fixture_config());
    let (ok, out, err) = run(&path, &["profile", "show", "one"]);
    assert!(ok, "{err}");
    for expected in [
        "profile: one",
        "tool_policy: read-only",
        "allowed_agents: fake, pi",
        "default_agent: pi",
        "conversation_key: user-field",
        "deadline_seconds: 1140",
        "keepalive_seconds: 20",
        "stream_default: true",
        "default_workspace: empty",
        "old.alias = orion",
    ] {
        assert!(out.contains(expected), "missing '{expected}' in:\n{out}");
    }
    assert!(!out.contains("token"));

    let (ok, _, err) = run(&path, &["profile", "show", "ghost"]);
    assert!(!ok);
    assert!(err.contains("not found"), "{err}");
}

#[test]
fn set_all_flags_preserve_comments_quoted_keys_crlf_and_bom() {
    let original = format!("\u{feff}{}", crlf(&fixture_config()));
    let (dir, path) = setup(&original);
    let ws1 = tempfile::tempdir().expect("ws1");
    let ws2 = tempfile::tempdir().expect("ws2");
    let ws1_str = ws1.path().to_str().expect("utf8");
    let ws2_str = ws2.path().to_str().expect("utf8");

    let (ok, out, err) = run(
        &path,
        &[
            "profile",
            "set",
            "one",
            "--policy",
            "all",
            "--agents",
            "fake,pi,agy",
            "--default-agent",
            "agy",
            "--add-workspace",
            ws1_str,
            "--add-workspace",
            ws2_str,
            "--add-model",
            "mistral/*",
            "--add-model",
            "openrouter/*",
            "--add-subscription",
            "anthropic/*",
            "--add-model",
            "free",
            "--alias",
            "gemma4:31b=free",
            "--unalias",
            "old.alias",
            "--conversation-key",
            "header:x-conv",
            "--deadline",
            "300",
        ],
    );
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    // One line per widening: policy, 2 workspaces, agy agent, 3 models, 1 subscription.
    let widening_lines: Vec<&str> = out.lines().filter(|l| l.starts_with("widening:")).collect();
    assert_eq!(widening_lines.len(), 8, "unexpected widenings:\n{out}");
    assert!(out.contains("tool_policy 'all'"));
    assert!(out.contains("agent 'agy'"));
    assert!(out.contains("model 'mistral/*'"));
    assert!(out.contains("model 'openrouter/*'"));
    assert!(out.contains("model 'free'"));
    assert!(out.contains("subscription 'anthropic/*'"));

    // BOM and CRLF kept, comments kept, untouched profiles/tables byte-identical.
    let bytes = std::fs::read(&path).expect("read bytes");
    assert_eq!(&bytes[..3], &[0xEF, 0xBB, 0xBF]);
    assert_ne!(&bytes[3..6], &[0xEF, 0xBB, 0xBF]);
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(no_lone_lf(&after), "{after:?}");
    assert!(after.contains("# header comment"));
    assert!(after.contains("# keep token comment"));
    assert!(after.contains("# keep policy comment"));
    assert!(after.contains("# trailing comment"));
    let tail_marker = "# client two";
    assert_eq!(
        after.split_once(tail_marker).unwrap().1,
        original.split_once(tail_marker).unwrap().1
    );

    // Backup holds the exact previous text (BOM + CRLF).
    let bak = dir.path().join("gateway.toml.bak");
    assert_eq!(std::fs::read_to_string(&bak).expect("bak"), original);

    let cfg = Config::load_from_path(&path).expect("loads");
    let p = &cfg.profiles["one"];
    assert_eq!(p.tool_policy.as_str(), "all");
    assert_eq!(p.allowed_agents, vec!["fake", "pi", "agy"]);
    assert_eq!(p.default_agent.as_deref(), Some("agy"));
    assert_eq!(p.workspace_dirs.len(), 2);
    assert_eq!(p.models, vec!["mistral/*", "openrouter/*", "free"]);
    assert_eq!(p.subscriptions, vec!["anthropic/*"]);
    assert_eq!(p.aliases.get("gemma4:31b").map(String::as_str), Some("free"));
    assert!(!p.aliases.contains_key("old.alias"));
    assert_eq!(String::from(p.conversation_key.clone()), "header:x-conv");
    assert_eq!(p.deadline_seconds, 300);

    // Now narrow / remove items: no widening lines printed, backup rolls to `after`.
    let (ok, out2, err2) = run(
        &path,
        &[
            "profile",
            "set",
            "one",
            "--policy",
            "read-only",
            "--default-agent",
            "pi",
            "--agents",
            "fake,pi",
            "--remove-workspace",
            ws2_str,
            "--remove-model",
            "free",
            "--remove-subscription",
            "anthropic/*",
            "--unalias",
            "gemma4:31b",
        ],
    );
    assert!(ok, "{err2}");
    assert!(!out2.contains("widening:"), "narrowing should not widen:\n{out2}");
    assert_eq!(std::fs::read_to_string(&bak).expect("bak"), after);

    let cfg2 = Config::load_from_path(&path).expect("loads");
    let p2 = &cfg2.profiles["one"];
    assert_eq!(p2.tool_policy.as_str(), "read-only");
    assert_eq!(p2.workspace_dirs.len(), 1);
    assert_eq!(p2.models, vec!["mistral/*", "openrouter/*"]);
    assert!(p2.subscriptions.is_empty());
    assert!(p2.aliases.is_empty());
}

#[test]
fn set_add_model_chain_refuses_and_names_every_missing_entry() {
    let text = fixture_config();
    let (dir, path) = setup(&text);
    // Allow only openrouter/* first; mistral and anthropic are missing.
    let (ok, _, err) = run(
        &path,
        &[
            "profile",
            "set",
            "one",
            "--add-model",
            "openrouter/*",
            "--add-model",
            "free",
        ],
    );
    assert!(!ok);
    assert!(err.contains("mistral/ministral-8b-latest"), "{err}");
    assert!(err.contains("anthropic/claude-sonnet-5-5"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
    assert!(!dir.path().join("gateway.toml.bak").exists());
}

#[test]
fn backup_written_on_add_and_not_on_refusal() {
    let text = fixture_config();
    let (dir, path) = setup(&text);
    let bak = dir.path().join("gateway.toml.bak");

    // Refused command writes no .bak.
    let (ok, _, err) = run(&path, &["profile", "set", "one", "--deadline", "0"]);
    assert!(!ok);
    assert!(err.contains("deadline_seconds"), "{err}");
    assert!(!bak.exists(), "refused command must not write .bak");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);

    // Refused alias pointing at a subscription writes no .bak.
    let (ok, _, err) = run(
        &path,
        &[
            "profile",
            "set",
            "one",
            "--alias",
            "orion=anthropic/claude-sonnet-5-5",
        ],
    );
    assert!(!ok);
    assert!(err.contains("subscription"), "{err}");
    assert!(!bak.exists());

    // Refused empty set writes no .bak.
    let (ok, _, _) = run(&path, &["profile", "set", "one"]);
    assert!(!ok);
    assert!(!bak.exists());

    // Successful profile add writes .bak with exact previous text.
    let (ok, _, err) = run(&path, &["profile", "add", "three"]);
    assert!(ok, "{err}");
    assert_eq!(std::fs::read_to_string(&bak).expect("bak"), text);
    let after_add = std::fs::read_to_string(&path).expect("read");

    // Subsequent refused command leaves .bak holding `text` (does not clobber it).
    let (ok, _, _) = run(&path, &["profile", "set", "one", "--remove-model", "nope/*"]);
    assert!(!ok);
    assert_eq!(std::fs::read_to_string(&bak).expect("bak"), text);
    assert_eq!(std::fs::read_to_string(&path).expect("read"), after_add);
}

#[test]
fn set_works_with_inline_aliases_and_quoted_profile_headers() {
    let text = "\
[gateway]\n\
model_name = \"orion\"\n\
\n\
[profiles.\"one\"]\n\
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"\n\
aliases = { \"foo\" = \"orion\" }\n";
    let (_dir, path) = setup(text);
    let (ok, _, err) = run(
        &path,
        &[
            "profile",
            "set",
            "one",
            "--alias",
            "bar=orion",
            "--unalias",
            "foo",
        ],
    );
    assert!(ok, "{err}");
    let cfg = Config::load_from_path(&path).expect("loads");
    assert_eq!(
        cfg.profiles["one"].aliases.get("bar").map(String::as_str),
        Some("orion")
    );
    assert!(!cfg.profiles["one"].aliases.contains_key("foo"));
}

#[test]
fn set_refuses_workspace_overlap_and_removes_stale_workspace() {
    let (dir, path) = setup(&fixture_config());
    let folder = dir.path().to_str().expect("utf8").to_string();
    let (ok, _, err) = run(&path, &["profile", "set", "one", "--add-workspace", &folder]);
    assert!(!ok);
    assert!(err.contains("workspace"), "{err}");
    assert!(!dir.path().join("gateway.toml.bak").exists());

    // Even if a listed workspace folder was deleted on disk, --remove-workspace can still clean it up.
    let stale_ws = tempfile::tempdir().expect("ws");
    let stale_str = stale_ws.path().to_str().expect("utf8").to_string();
    let (ok, _, err) = run(&path, &["profile", "set", "one", "--add-workspace", &stale_str]);
    assert!(ok, "{err}");
    drop(stale_ws);
    assert!(Config::load_from_path(&path).is_err());

    let (ok, _, err) = run(
        &path,
        &["profile", "set", "one", "--remove-workspace", &stale_str],
    );
    assert!(ok, "{err}");
    assert!(Config::load_from_path(&path).is_ok());
}

#[test]
fn b2_array_comments_preserved_across_edits_and_noop() {
    let ws1 = tempfile::tempdir().expect("ws1");
    let ws2 = tempfile::tempdir().expect("ws2");
    let w1 = ws1.path().to_string_lossy().replace('\\', "/");
    let w2 = ws2.path().to_string_lossy().replace('\\', "/");
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[models.mistral]
base_url = \"https://api.mistral.ai/v1\"

[models.openrouter]
base_url = \"https://openrouter.ai/api/v1\"

[subscriptions.anthropic]
type = \"anthropic\"

[subscriptions.ag]
type = \"antigravity\"

[profiles.one]
token = \"{TOKEN_A}\"
workspace_dirs = [
    # keep ws comment
    \"{w1}\", # inline ws comment
]
models = [
    # keep model comment
    \"mistral/*\", # inline model comment
]
subscriptions = [
    # keep sub comment
    \"anthropic/*\", # inline sub comment
]
"
    );

    // No-op add keeps comments untouched
    let (_d0, p0) = setup(&text);
    let (ok, _, err) = run(&p0, &["profile", "set", "one", "--add-model", "mistral/*"]);
    assert!(ok, "{err}");
    assert_eq!(std::fs::read_to_string(&p0).expect("read"), text);

    // Adding new workspace, model, and subscription preserves all comments
    let (_d1, p1) = setup(&text);
    let (ok, _, err) = run(
        &p1,
        &[
            "profile",
            "set",
            "one",
            "--add-workspace",
            &w2,
            "--add-model",
            "openrouter/*",
            "--add-subscription",
            "ag/*",
        ],
    );
    assert!(ok, "{err}");
    let after = std::fs::read_to_string(&p1).expect("read");
    for comment in [
        "# keep ws comment",
        "# inline ws comment",
        "# keep model comment",
        "# inline model comment",
        "# keep sub comment",
        "# inline sub comment",
    ] {
        assert!(after.contains(comment), "lost {comment} in:\n{after}");
    }
    assert!(Config::load_from_path(&p1).is_ok());
}

#[test]
fn b3_remove_drops_every_duplicate_match() {
    let ws = tempfile::tempdir().expect("ws");
    let w_fwd = ws.path().to_string_lossy().replace('\\', "/");
    let w_bwd = ws.path().to_string_lossy().replace('\\', "\\\\");
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[models.mistral]
base_url = \"https://api.mistral.ai/v1\"

[subscriptions.anthropic]
type = \"anthropic\"

[profiles.one]
token = \"{TOKEN_A}\"
models = [\"mistral/*\", \"mistral/*\"]
subscriptions = [\"anthropic/*\", \"anthropic/*\"]
workspace_dirs = [\"{w_fwd}\", \"{w_bwd}\"]
"
    );
    let (_d, path) = setup(&text);
    let (ok, _, err) = run(
        &path,
        &[
            "profile",
            "set",
            "one",
            "--remove-model",
            "mistral/*",
            "--remove-subscription",
            "anthropic/*",
            "--remove-workspace",
            &w_fwd,
        ],
    );
    assert!(ok, "{err}");
    let cfg = Config::load_from_path(&path).expect("loads");
    let p = &cfg.profiles["one"];
    assert!(p.models.is_empty(), "{:?}", p.models);
    assert!(p.subscriptions.is_empty(), "{:?}", p.subscriptions);
    assert!(p.workspace_dirs.is_empty(), "{:?}", p.workspace_dirs);
}

#[test]
fn b4_removing_last_workspace_on_gateway_default_prints_widening() {
    let ws = tempfile::tempdir().expect("ws");
    let ws_str = ws.path().to_string_lossy().replace('\\', "/");
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[profiles.one]
token = \"{TOKEN_A}\"
tool_policy = \"all\"
default_workspace = \"gateway\"
workspace_dirs = [\"{ws_str}\"]
"
    );
    let (_d, path) = setup(&text);
    let (ok, out, err) = run(&path, &["profile", "set", "one", "--remove-workspace", &ws_str]);
    assert!(ok, "{err}");
    let widenings: Vec<&str> = out.lines().filter(|l| l.starts_with("widening:")).collect();
    assert_eq!(widenings.len(), 1, "{out}");
    assert!(widenings[0].contains("gateway"), "{out}");
}

#[test]
fn s2_unalias_and_out_of_order_profile_remove_preserve_section_comments() {
    let unalias_cfg = format!(
        "\
[gateway]
model_name = \"orion\"

[profiles.one]
token = \"{TOKEN_A}\"

# KEEP SECTION COMMENT ABOVE ALIASES

[profiles.one.aliases]
foo = \"orion\"

[profiles.two]
token = \"{TOKEN_B}\"
"
    );
    let (_d, path) = setup(&unalias_cfg);
    let (ok, _, err) = run(&path, &["profile", "set", "one", "--unalias", "foo"]);
    assert!(ok, "{err}");
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(after.contains("# KEEP SECTION COMMENT ABOVE ALIASES"), "{after}");
    assert!(!after.contains("aliases"), "{after}");

    let out_of_order_cfg = format!(
        "\
[gateway]
model_name = \"orion\"

[profiles.one]
token = \"{TOKEN_A}\"

[profiles.two]
token = \"{TOKEN_B}\"

# KEEP SECTION COMMENT ABOVE OUT-OF-ORDER ALIASES

[profiles.one.aliases]
foo = \"orion\"

[models.m]
base_url = \"https://example.com\"
"
    );
    let (_d2, path2) = setup(&out_of_order_cfg);
    let (ok, _, err) = run(&path2, &["profile", "remove", "one"]);
    assert!(ok, "{err}");
    let after2 = std::fs::read_to_string(&path2).expect("read");
    assert!(
        after2.contains("# KEEP SECTION COMMENT ABOVE OUT-OF-ORDER ALIASES"),
        "{after2}"
    );
}

#[test]
fn s3_remove_stale_workspace_with_trailing_slash() {
    let ws = tempfile::tempdir().expect("ws");
    let ws_no_slash = ws.path().to_string_lossy().replace('\\', "/");
    let ws_with_slash = format!("{ws_no_slash}/");
    drop(ws);

    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[profiles.one]
token = \"{TOKEN_A}\"
workspace_dirs = [\"{ws_with_slash}\"]
"
    );
    let (_d, path) = setup(&text);
    let (ok, _, err) = run(
        &path,
        &["profile", "set", "one", "--remove-workspace", &ws_no_slash],
    );
    assert!(ok, "{err}");
    assert!(
        Config::load_from_path(&path).expect("loads").profiles["one"]
            .workspace_dirs
            .is_empty()
    );
}

#[test]
fn n1_duplicate_agents_print_one_widening_line_per_new_agent() {
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[agents.pi]
command = \"pi\"
transport = \"pi-rpc\"

[profiles.one]
token = \"{TOKEN_A}\"
allowed_agents = [\"fake\"]
"
    );
    let (_d, path) = setup(&text);
    let (ok, out, err) = run(&path, &["profile", "set", "one", "--agents", "fake,pi,pi"]);
    assert!(ok, "{err}");
    let pi_widenings: Vec<&str> = out
        .lines()
        .filter(|l| l.starts_with("widening:") && l.contains("'pi'"))
        .collect();
    assert_eq!(pi_widenings.len(), 1, "{out}");
}

#[test]
fn noop_profile_set_add_model_writes_nothing_and_leaves_bak() {
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[models.mistral]
base_url = \"https://api.mistral.ai/v1\"
keys = [\"env:MISTRAL_KEY\"]

[profiles.one]
token = \"{TOKEN_A}\"
models = [\"mistral/*\"]
"
    );
    let (dir, path) = setup(&text);
    let bak = gateway::config_edit::backup_path(&path);

    // Without an existing .bak, none is created.
    let (ok, out, err) = run(&path, &["profile", "set", "one", "--add-model", "mistral/*"]);
    assert!(ok, "{err}");
    assert_eq!(out, "Nothing changed.\n", "{out:?}");
    assert_eq!(std::fs::read(&path).unwrap(), text.as_bytes());
    assert!(!bak.exists(), "no-op must not create .bak");

    // With an existing .bak, it is left byte for byte unchanged.
    let bak_bytes = b"# previous backup\r\n";
    std::fs::write(&bak, bak_bytes).unwrap();
    let (ok, out, err) = run(&path, &["profile", "set", "one", "--add-model", "mistral/*"]);
    assert!(ok, "{err}");
    assert_eq!(out, "Nothing changed.\n", "{out:?}");
    assert_eq!(std::fs::read(&path).unwrap(), text.as_bytes());
    assert_eq!(std::fs::read(&bak).unwrap(), bak_bytes);

    let names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names.len(), 2, "no temp files should remain: {names:?}");
}

#[test]
fn noop_profile_set_different_quote_style_writes_nothing() {
    let text = format!(
        "\
[gateway]
model_name = 'orion'

[profiles.one]
token = '{TOKEN_A}'
tool_policy = 'read-only'
"
    );
    let (_dir, path) = setup(&text);
    let bak = gateway::config_edit::backup_path(&path);

    let (ok, out, err) = run(&path, &["profile", "set", "one", "--policy", "read-only"]);
    assert!(ok, "{err}");
    assert_eq!(out, "Nothing changed.\n", "{out:?}");
    assert_eq!(std::fs::read(&path).unwrap(), text.as_bytes());
    assert!(!bak.exists(), "quote-only change must not create .bak");
}

#[test]
fn real_change_still_writes_and_rolls_bak() {
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[profiles.one]
token = \"{TOKEN_A}\"
tool_policy = \"read-only\"
"
    );
    let (_dir, path) = setup(&text);
    let bak = gateway::config_edit::backup_path(&path);

    let (ok, out, err) = run(&path, &["profile", "set", "one", "--policy", "all"]);
    assert!(ok, "{err}");
    assert!(out.contains("Updated profile 'one'."), "{out}");
    assert_eq!(std::fs::read(&bak).unwrap(), text.as_bytes());
    let updated = std::fs::read_to_string(&path).unwrap();
    assert_ne!(updated, text);
    assert_eq!(
        Config::load_from_str(&updated).unwrap().profiles["one"].tool_policy,
        gateway::policy::PolicyLevel::All
    );
}

#[test]
fn noop_chain_set_same_entries_writes_nothing() {
    let text = fixture_config();
    let (_dir, path) = setup(&text);
    let bak = gateway::config_edit::backup_path(&path);

    let (ok, out, err) = run(
        &path,
        &[
            "chain",
            "set",
            "free",
            "openrouter/openrouter/free",
            "mistral/ministral-8b-latest",
            "anthropic/claude-sonnet-5-5",
        ],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "Nothing changed.\n", "{out:?}");
    assert_eq!(std::fs::read(&path).unwrap(), text.as_bytes());
    assert!(!bak.exists(), "no-op chain set must not create .bak");
}
