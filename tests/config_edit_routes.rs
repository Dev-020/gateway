//! S2: `gateway upstream list/add/remove`, `gateway chain list/set/remove`, and
//! `gateway sub add/remove`, plus backup-failure safety.

use assert_cmd::Command;
use gateway::config::Config;
use std::path::{Path, PathBuf};

const TOKEN_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const TOKEN_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn base_fixture() -> String {
    "\
# header comment\n\
[gateway]\n\
model_name = \"orion\"\n\
\n\
[profiles.one]\n\
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" # keep token\n\
models = [\"mistral/*\"]\n\
subscriptions = [\"anthropic/*\"]\n\
\n\
[profiles.one.aliases]\n\
\"my:fast\" = \"mistral/ministral-8b\"\n\
\n\
[profiles.two]\n\
token = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n\
\n\
[agents.pi]\n\
transport = \"pi-rpc\"\n\
command = \"pi\"\n\
\n\
[models.mistral]\n\
base_url = \"https://api.mistral.ai/v1\"\n\
keys = [\"!node secret_script.js --flag=TOPSECRET\", \"env:MISTRAL_0\", \"dotenv:C:/keys/.env#MISTRAL_1\"]\n\
models = [\"ministral-8b\"]\n\
\n\
[subscriptions.anthropic]\n\
type = \"anthropic\"\n\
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
fn upstream_list_add_remove_and_secret_safety() {
    let original = format!("\u{feff}{}", crlf(&base_fixture()));
    let (dir, path) = setup(&original);

    // `list` never prints !command command line, shows env: and dotenv:
    let (ok, out, err) = run(&path, &["upstream", "list"]);
    assert!(ok, "{err}");
    assert!(
        out.contains("keys=command,env:MISTRAL_0,dotenv:C:/keys/.env#MISTRAL_1"),
        "{out}"
    );
    assert!(
        !out.contains("TOPSECRET") && !out.contains("secret_script.js"),
        "{out}"
    );

    // Refused literal key and userinfo base_url without echoing secrets, no .bak
    let (ok, out_bad, err_bad) = run(
        &path,
        &[
            "upstream",
            "add",
            "openrouter",
            "--base-url",
            "https://openrouter.ai/api/v1",
            "--key",
            "sk-or-v1-LITERAL-CANARY-999",
        ],
    );
    assert!(!ok);
    assert!(!out_bad.contains("LITERAL-CANARY-999") && !err_bad.contains("LITERAL-CANARY-999"));
    assert!(!dir.path().join("gateway.toml.bak").exists());
    assert_eq!(std::fs::read_to_string(&path).expect("read"), original);

    let (ok, out_bad, err_bad) = run(
        &path,
        &[
            "upstream",
            "add",
            "openrouter",
            "--base-url",
            "https://myuser:MYSECRET@openrouter.ai/api/v1",
        ],
    );
    assert!(!ok);
    assert!(!out_bad.contains("MYSECRET") && !err_bad.contains("MYSECRET"));
    assert!(!out_bad.contains("myuser") && !err_bad.contains("myuser"));
    assert!(!dir.path().join("gateway.toml.bak").exists());

    // Name clashes refused (gateway model_name, existing, subscription, agent)
    for bad_name in ["orion", "mistral", "anthropic", "pi"] {
        let (ok, _, err) = run(
            &path,
            &[
                "upstream",
                "add",
                bad_name,
                "--base-url",
                "https://example.com/v1",
            ],
        );
        assert!(!ok, "upstream '{bad_name}' should be refused: {err}");
    }

    // Happy-path add keeps BOM, CRLF, comments, writes .bak
    let (ok, out, err) = run(
        &path,
        &[
            "upstream",
            "add",
            "openrouter",
            "--base-url",
            "https://openrouter.ai/api/v1",
            "--key",
            "env:OPENROUTER_0",
            "--model",
            "openrouter/free",
        ],
    );
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    let bytes = std::fs::read(&path).expect("bytes");
    assert_eq!(&bytes[..3], &[0xEF, 0xBB, 0xBF]);
    assert_ne!(&bytes[3..6], &[0xEF, 0xBB, 0xBF]);
    let after_add = std::fs::read_to_string(&path).expect("read");
    assert!(no_lone_lf(&after_add));
    assert!(after_add.contains("# header comment") && after_add.contains("# trailing comment"));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("gateway.toml.bak")).expect("bak"),
        original
    );
    assert!(Config::load_from_path(&path).is_ok());

    // Remove unused openrouter succeeds
    let (ok, out, err) = run(&path, &["upstream", "remove", "openrouter"]);
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    assert!(
        !Config::load_from_path(&path)
            .expect("loads")
            .models
            .contains_key("openrouter")
    );

    // Remove used mistral refuses and names EVERY user
    let before_fail = std::fs::read_to_string(&path).expect("read");
    let (ok, _, err) = run(&path, &["upstream", "remove", "mistral"]);
    assert!(!ok);
    assert!(err.contains("profile 'one' models"), "{err}");
    assert!(err.contains("profile 'one' alias 'my:fast'"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before_fail);
}

#[test]
fn chain_list_set_allow_and_remove_cross_checks() {
    let mut text = base_fixture();
    text.push_str(
        "[models.openrouter]\nbase_url = \"https://openrouter.ai/api/v1\"\nkeys = [\"env:OR_0\"]\n",
    );
    let (dir, path) = setup(&text);

    let (ok, out, err) = run(&path, &["chain", "list"]);
    assert!(ok, "{err}");
    assert!(out.contains("No chains configured."), "{out}");

    // `chain set` without `--allow` writes chain and prints which profiles cannot reach it
    let (ok, out, err) = run(
        &path,
        &[
            "chain",
            "set",
            "free",
            "openrouter/openrouter/free",
            "mistral/ministral-8b",
            "anthropic/claude-sonnet-5-5",
            "--cooldown",
            "45",
        ],
    );
    assert!(ok, "{err}");
    assert!(out.contains("one") && out.contains("two"), "{out}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("gateway.toml.bak")).expect("bak"),
        text
    );

    let (ok, out, err) = run(&path, &["chain", "list"]);
    assert!(ok, "{err}");
    assert!(out.contains("free  cooldown_seconds=45  models=openrouter/openrouter/free,mistral/ministral-8b,anthropic/claude-sonnet-5-5"), "{out}");

    // `chain set --allow one` adds only what `one` is missing (already had mistral/* and anthropic/*)
    let (ok, out, err) = run(
        &path,
        &[
            "chain",
            "set",
            "free",
            "openrouter/openrouter/free",
            "mistral/ministral-8b",
            "anthropic/claude-sonnet-5-5",
            "--allow",
            "one",
        ],
    );
    assert!(ok, "{err}");
    let widenings: Vec<&str> = out.lines().filter(|l| l.starts_with("widening:")).collect();
    assert_eq!(widenings.len(), 2, "{out}");
    assert!(out.contains("openrouter/openrouter/free"), "{out}");
    assert!(out.contains("model 'free'"), "{out}");
    let cfg = Config::load_from_path(&path).expect("loads");
    assert_eq!(cfg.chains["free"].cooldown_seconds, 45);
    assert_eq!(
        cfg.profiles["one"].models,
        vec!["mistral/*", "openrouter/openrouter/free", "free"]
    );

    // Add alias pointing to `free` on profile `two` too, then verify `chain remove` names BOTH users
    let (ok, _, err) = run(&path, &["profile", "set", "two", "--alias", "cheap=free"]);
    assert!(ok, "{err}");
    let before_refusal = std::fs::read_to_string(&path).expect("read");
    let (ok, _, err) = run(&path, &["chain", "remove", "free"]);
    assert!(!ok);
    assert!(err.contains("profile 'one' models"), "{err}");
    assert!(err.contains("profile 'two' alias 'cheap'"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before_refusal);

    // Also `upstream remove mistral` must now name chain `free`, profile `one` models, and alias `my:fast`
    let (ok, _, err) = run(&path, &["upstream", "remove", "mistral"]);
    assert!(!ok);
    assert!(err.contains("chain 'free'"), "{err}");
    assert!(err.contains("profile 'one' models"), "{err}");
    assert!(err.contains("profile 'one' alias 'my:fast'"), "{err}");

    // Clean up users and remove chain
    assert!(run(&path, &["profile", "set", "one", "--remove-model", "free"]).0);
    assert!(run(&path, &["profile", "set", "two", "--unalias", "cheap"]).0);
    let (ok, out, err) = run(&path, &["chain", "remove", "free"]);
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    assert!(
        !Config::load_from_path(&path)
            .expect("loads")
            .chains
            .contains_key("free")
    );
}

#[test]
fn sub_add_and_remove_cross_checks_and_stored_login() {
    let text = base_fixture();
    let (dir, path) = setup(&text);
    let data_dir = dir.path().join("data");
    let data_str = data_dir.to_str().expect("utf8");

    // Refused Windows reserved name & clashes
    for bad in ["con", "nul", "orion", "mistral", "anthropic", "pi"] {
        let (ok, _, _) = run(&path, &["sub", "add", bad, "--type", "antigravity"]);
        assert!(!ok, "sub '{bad}' must be refused");
    }

    // Happy-path `sub add` (antigravity with --model)
    let (ok, out, err) = run(
        &path,
        &[
            "sub",
            "add",
            "ag-free",
            "--type",
            "antigravity",
            "--model",
            "gemini-3-flash",
            "--model",
            "gemini-4-hydrogen-low",
        ],
    );
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    let cfg = Config::load_from_path(&path).expect("loads");
    assert_eq!(cfg.subscriptions["ag-free"].kind.as_str(), "antigravity");
    assert_eq!(
        cfg.subscriptions["ag-free"].models.as_deref(),
        Some(&["gemini-3-flash".to_string(), "gemini-4-hydrogen-low".to_string()][..])
    );

    // Wire ag-free into a chain, profile subscriptions, profile alias, AND create a stored login file
    assert!(
        run(
            &path,
            &[
                "chain",
                "set",
                "ag-chain",
                "ag-free/gemini-3-flash",
                "--allow",
                "one"
            ]
        )
        .0
    );
    assert!(
        run(
            &path,
            &["profile", "set", "two", "--alias", "ag=ag-free/gemini-3-flash"]
        )
        .0
    );
    let subs_dir = data_dir.join("subscriptions");
    std::fs::create_dir_all(&subs_dir).expect("mkdir");
    std::fs::write(
        subs_dir.join("ag-free.json"),
        r#"{"access":"a","refresh":"r","expires_at_unix":9999999999}"#,
    )
    .expect("write token");

    // `sub remove` refuses and names EVERY user plus stored login
    let before = std::fs::read_to_string(&path).expect("read");
    let (ok, _, err) = run(&path, &["sub", "--data-dir", data_str, "remove", "ag-free"]);
    assert!(!ok);
    assert!(err.contains("chain 'ag-chain'"), "{err}");
    assert!(err.contains("profile 'one' subscriptions"), "{err}");
    assert!(err.contains("profile 'two' alias 'ag'"), "{err}");
    assert!(err.contains("gateway sub logout ag-free"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before);

    // Remove config users; still refused while stored login exists!
    assert!(run(&path, &["profile", "set", "one", "--remove-model", "ag-chain"]).0);
    assert!(run(&path, &["chain", "remove", "ag-chain"]).0);
    assert!(
        run(
            &path,
            &[
                "profile",
                "set",
                "one",
                "--remove-subscription",
                "ag-free/gemini-3-flash"
            ]
        )
        .0
    );
    assert!(run(&path, &["profile", "set", "two", "--unalias", "ag"]).0);

    let (ok, _, err) = run(&path, &["sub", "remove", "ag-free", "--data-dir", data_str]);
    assert!(!ok);
    assert!(err.contains("gateway sub logout ag-free"), "{err}");

    // Logout removes stored login, then `sub remove` succeeds
    let (ok, _, err) = run(&path, &["sub", "logout", "ag-free", "--data-dir", data_str]);
    assert!(ok, "{err}");
    let (ok, out, err) = run(&path, &["sub", "remove", "ag-free", "--data-dir", data_str]);
    assert!(ok, "{err}");
    assert!(out.contains("Restart gateway serve for the change to take effect."));
    assert!(
        !Config::load_from_path(&path)
            .expect("loads")
            .subscriptions
            .contains_key("ag-free")
    );
}

#[test]
fn directory_at_backup_path_fails_with_config_untouched() {
    let text = base_fixture();
    let (dir, path) = setup(&text);
    std::fs::create_dir(dir.path().join("gateway.toml.bak")).expect("mkdir bak");

    let (ok, out, err) = run(
        &path,
        &[
            "upstream",
            "add",
            "openrouter",
            "--base-url",
            "https://openrouter.ai/api/v1",
        ],
    );
    assert!(!ok);
    assert!(err.contains("cannot write backup"), "{err}");
    assert!(!out.contains("Added upstream"));
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
}

#[test]
fn b1_hyphen_leading_secrets_are_refused_without_echoing() {
    let text = base_fixture();
    let (_dir, path) = setup(&text);
    let canary = "SECRET_HYPHEN_CANARY_987654";

    let (ok, out, err) = run(
        &path,
        &[
            "upstream",
            "add",
            "u",
            "--base-url",
            "https://example.com/v1",
            "--key",
            &format!("--{canary}"),
        ],
    );
    assert!(!ok);
    assert!(!out.contains(canary) && !err.contains(canary), "{err}");

    let (ok, out, err) = run(
        &path,
        &[
            "upstream",
            "add",
            "u",
            "--base-url",
            &format!("--https://alice:{canary}@example.com/v1"),
        ],
    );
    assert!(!ok);
    assert!(!out.contains(canary) && !err.contains(canary), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);
}

#[test]
fn b2_chain_set_allow_keeps_multiline_array_comments() {
    let text = "\
[gateway]
model_name = \"orion\"

[models.mistral]
base_url = \"https://api.mistral.ai/v1\"

[models.openrouter]
base_url = \"https://openrouter.ai/api/v1\"

[profiles.one]
token = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"
models = [
    # keep model comment
    \"mistral/*\", # inline model comment
]
";
    let (_dir, path) = setup(text);
    let (ok, _, err) = run(
        &path,
        &[
            "chain",
            "set",
            "free",
            "mistral/a",
            "openrouter/b",
            "--allow",
            "one",
        ],
    );
    assert!(ok, "{err}");
    let after = std::fs::read_to_string(&path).expect("read");
    assert!(after.contains("# keep model comment"), "{after}");
    assert!(after.contains("# inline model comment"), "{after}");
    assert!(Config::load_from_path(&path).is_ok());
}

#[test]
fn s4_chain_set_and_loader_refuse_whitespace_only_model_id() {
    let text = base_fixture();
    let (_dir, path) = setup(&text);
    let (ok, _, err) = run(&path, &["chain", "set", "free", "mistral/   "]);
    assert!(!ok);
    assert!(err.contains("entry 'mistral/   '"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).expect("read"), text);

    let loader_err = Config::load_from_str(&format!("{text}\n[chains.free]\nmodels = [\"mistral/   \"]\n"))
        .unwrap_err()
        .to_string();
    assert!(loader_err.contains("mistral/   "), "{loader_err}");
}
