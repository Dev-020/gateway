//! S3: `gateway agent list/set/remove`.

use assert_cmd::Command;
use gateway::config::Config;
use std::path::{Path, PathBuf};

const TOKEN_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TOKEN_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn fixture() -> String {
    "\
# top comment\n\
[gateway]\n\
model_name = \"orion\"\n\
\n\
[profiles.one]\n\
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" # keep\n\
allowed_agents = [\"fake\", \"pi\"]\n\
default_agent = \"pi\"\n\
\n\
[profiles.one.aliases]\n\
work = \"orion/pi\"\n\
\n\
[profiles.two]\n\
token = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n\
allowed_agents = [\"pi\"]\n\
\n\
[agents.pi]\n\
transport = \"pi-rpc\"\n\
command = \"pi\" # keep pi comment\n\
provider = \"ollama\"\n\
model = \"gemma4:31b-cloud\"\n\
key_command = \"node secret_pi.js --token=CANARY_CMD\"\n\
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
fn agent_list_and_set_preserve_crlf_bom_and_refuse_secrets_and_unknown_create() {
    let original = format!("\u{feff}{}", crlf(&fixture()));
    let (dir, path) = setup(&original);

    // `agent list` masks key_command / !command to `command`
    let (ok, out, err) = run(&path, &["agent", "list"]);
    assert!(ok, "{err}");
    assert!(out.contains("pi  transport=pi-rpc  command=pi"), "{out}");
    assert!(out.contains("key=command"), "{out}");
    assert!(
        !out.contains("CANARY_CMD") && !out.contains("secret_pi.js"),
        "{out}"
    );

    // Refused: creating a missing table for an unknown agent name
    let (ok, _, err) = run(&path, &["agent", "set", "unknown", "--model", "x"]);
    assert!(!ok);
    assert!(err.contains("claude, agy, pi"), "{err}");
    assert!(!dir.path().join("gateway.toml.bak").exists());

    // Refused: literal key never echoed
    let (ok, out_bad, err_bad) = run(&path, &["agent", "set", "pi", "--key", "sk-CANARY-AGENT-KEY"]);
    assert!(!ok);
    assert!(!out_bad.contains("sk-CANARY-AGENT-KEY") && !err_bad.contains("sk-CANARY-AGENT-KEY"));
    assert!(!dir.path().join("gateway.toml.bak").exists());

    // Refused: --base-url is not built (D2: no)
    let (ok, _, _) = run(
        &path,
        &["agent", "set", "pi", "--base-url", "https://example.com"],
    );
    assert!(!ok);

    // Update `[agents.pi]` replacing `key_command` cleanly with `key`, plus BOM/CRLF/comments preserved
    let (ok, out, err) = run(
        &path,
        &[
            "agent",
            "set",
            "pi",
            "--provider",
            "openrouter",
            "--model",
            "qwen/qwen3",
            "--key",
            "dotenv:C:/keys/.env#OR_0",
            "--profile-dir",
            "%LOCALAPPDATA%/gateway/engines/pi-custom",
            "--load-profile-extensions",
            "true",
        ],
    );
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    let bytes = std::fs::read(&path).expect("bytes");
    assert_eq!(&bytes[..3], &[0xEF, 0xBB, 0xBF]);
    assert_ne!(&bytes[3..6], &[0xEF, 0xBB, 0xBF]);
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(no_lone_lf(&after));
    assert!(
        after.contains("# top comment")
            && after.contains("# keep pi comment")
            && after.contains("# trailing comment")
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("gateway.toml.bak")).expect("bak"),
        original
    );
    let cfg = Config::load_from_path(&path).expect("loads");
    let pi = &cfg.agents["pi"];
    assert_eq!(pi.provider.as_deref(), Some("openrouter"));
    assert_eq!(pi.model.as_deref(), Some("qwen/qwen3"));
    assert_eq!(pi.key.as_deref(), Some("dotenv:C:/keys/.env#OR_0"));
    assert_eq!(pi.key_command, None);
    assert!(pi.load_profile_extensions);

    // `agent list` now prints dotenv:C:/keys/.env#OR_0
    let (ok, out, err) = run(&path, &["agent", "list"]);
    assert!(ok, "{err}");
    assert!(out.contains("key=dotenv:C:/keys/.env#OR_0"), "{out}");
    assert!(out.contains("load_profile_extensions=true"), "{out}");

    // `agent set` creates missing tables for `claude` and `agy`
    let (ok, _, err) = run(&path, &["agent", "set", "claude", "--model", "claude-sonnet-5-5"]);
    assert!(ok, "{err}");
    let (ok, _, err) = run(
        &path,
        &["agent", "set", "agy", "--model", "gemini-3.8-flash-medium"],
    );
    assert!(ok, "{err}");
    let cfg = Config::load_from_path(&path).expect("loads");
    assert_eq!(cfg.agents["claude"].transport, "claude-stream-json");
    assert_eq!(cfg.agents["claude"].model.as_deref(), Some("claude-sonnet-5-5"));
    assert_eq!(cfg.agents["agy"].transport, "agy-acp");
    assert_eq!(
        cfg.agents["agy"].model.as_deref(),
        Some("gemini-3.8-flash-medium")
    );

    // Loader-refused field on `agy` (`--key`) leaves file untouched
    let before = std::fs::read_to_string(&path).expect("read");
    let (ok, _, err) = run(&path, &["agent", "set", "agy", "--key", "env:NOPE"]);
    assert!(!ok);
    assert!(err.contains("AGY"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before);
}

#[test]
fn agent_remove_refuses_naming_every_user_and_succeeds_when_unused() {
    let (_dir, path) = setup(&fixture());

    let before = std::fs::read_to_string(&path).expect("read");
    let (ok, _, err) = run(&path, &["agent", "remove", "pi"]);
    assert!(!ok);
    assert!(err.contains("profile 'one' allowed_agents"), "{err}");
    assert!(err.contains("profile 'one' default_agent"), "{err}");
    assert!(err.contains("profile 'one' alias 'work'"), "{err}");
    assert!(err.contains("profile 'two' allowed_agents"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before);

    // Create and remove an unused `claude` table
    assert!(run(&path, &["agent", "set", "claude", "--model", "claude-sonnet-5-5"]).0);
    let (ok, out, err) = run(&path, &["agent", "remove", "claude"]);
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    assert!(
        !Config::load_from_path(&path)
            .expect("loads")
            .agents
            .contains_key("claude")
    );

    // Drop every reference to `pi`, then `agent remove pi` succeeds
    assert!(
        run(
            &path,
            &[
                "profile",
                "set",
                "one",
                "--default-agent",
                "fake",
                "--agents",
                "fake",
                "--unalias",
                "work",
            ]
        )
        .0
    );
    assert!(run(&path, &["profile", "set", "two", "--agents", "fake"]).0);
    let (ok, out, err) = run(&path, &["agent", "remove", "pi"]);
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    assert!(
        !Config::load_from_path(&path)
            .expect("loads")
            .agents
            .contains_key("pi")
    );
}

#[test]
fn b1_agent_set_hyphen_leading_key_refused_without_echoing() {
    let text = fixture();
    let (_dir, path) = setup(&text);
    let canary = "AGENT_HYPHEN_CANARY_987654";
    let (ok, out, err) = run(&path, &["agent", "set", "pi", "--key", &format!("--{canary}")]);
    assert!(!ok);
    assert!(!out.contains(canary) && !err.contains(canary), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
}

#[test]
fn s1_agent_load_profile_extensions_true_prints_widening() {
    let text = "\
[gateway]
model_name = \"orion\"

[agents.pi]
command = \"pi\"
transport = \"pi-rpc\"

[profiles.one]
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"
allowed_agents = [\"fake\", \"pi\"]

[profiles.two]
token = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"
allowed_agents = [\"fake\"]
";
    let (_dir, path) = setup(text);
    let (ok, out, err) = run(
        &path,
        &["agent", "set", "pi", "--load-profile-extensions", "true"],
    );
    assert!(ok, "{err}");
    let widenings: Vec<&str> = out.lines().filter(|l| l.starts_with("widening:")).collect();
    assert_eq!(widenings.len(), 1, "{out}");
    assert!(widenings[0].contains("one"), "{out}");
    assert!(!widenings[0].contains("two"), "{out}");

    // Setting true again when already true prints no widening
    let (ok, out2, err2) = run(
        &path,
        &["agent", "set", "pi", "--load-profile-extensions", "true"],
    );
    assert!(ok, "{err2}");
    assert!(!out2.contains("widening:"), "{out2}");
}

#[test]
fn s2_agent_remove_implicit_table_preserves_child_section_comments() {
    let text = format!(
        "\
[gateway]
model_name = \"orion\"

[profiles.one]
token = \"{TOKEN_A}\"

# KEEP SECTION COMMENT ABOVE PI CAPABILITIES

[agents.pi.capabilities]
input = [\"text\", \"image\"]

[profiles.two]
token = \"{TOKEN_B}\"
"
    );
    let (_dir, path) = setup(&text);
    let (ok, _, err) = run(&path, &["agent", "remove", "pi"]);
    assert!(ok, "{err}");
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(
        after.contains("# KEEP SECTION COMMENT ABOVE PI CAPABILITIES"),
        "{after}"
    );
    assert!(!after.contains("agents.pi"), "{after}");
}
