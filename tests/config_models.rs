//! P5 S1: `[models.<name>]`, profile `models`, Pi's `key`, `check` and `init`.

use assert_cmd::Command;
use gateway::config::{Config, ConfigError};
use std::fs;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";
const CANARY: &str = "sk-canary-P5-KEYVALUE-9876543210";

fn load(body: &str) -> Result<Config, ConfigError> {
    Config::load_from_str(&format!("{body}\n[profiles.test]\ntoken = \"{TOKEN}\"\n"))
}

fn load_with_profile(models: &str, profile_extra: &str) -> Result<Config, ConfigError> {
    Config::load_from_str(&format!(
        "{models}\n[profiles.test]\ntoken = \"{TOKEN}\"\n{profile_extra}\n"
    ))
}

fn msg(r: Result<Config, ConfigError>) -> String {
    r.expect_err("expected a config error").to_string()
}

#[test]
fn upstream_parses_with_defaults_and_trims_the_trailing_slash() {
    let cfg = load(
        r#"
[models.mistral]
base_url = "https://api.mistral.ai/v1/"
keys = ["env:MISTRAL_KEY", "dotenv:C:/x/.env#MISTRAL_0", "!node get.js"]
models = ["ministral-8b-latest"]

[models.ollama-local]
base_url = "http://127.0.0.1:11434/v1"
"#,
    )
    .expect("valid");
    let m = &cfg.models["mistral"];
    assert_eq!(m.base_url(), "https://api.mistral.ai/v1");
    assert_eq!(m.keys.len(), 3);
    assert_eq!(
        m.models.as_deref(),
        Some(&["ministral-8b-latest".to_string()][..])
    );
    let local = &cfg.models["ollama-local"];
    assert!(local.keys.is_empty(), "zero keys is allowed");
    assert_eq!(local.models, None);
    assert_eq!(local.key_sources().expect("parse").len(), 0);
    assert_eq!(m.key_sources().expect("parse").len(), 3);
}

#[test]
fn no_models_table_means_no_upstreams() {
    let cfg = load("").expect("valid");
    assert!(cfg.models.is_empty());
}

#[test]
fn upstream_name_rules() {
    for bad in ["Mistral", "-x", "a_b", "a.b", "orion"] {
        let r = load(&format!(
            "[models.\"{bad}\"]\nbase_url = \"https://x.example/v1\"\n"
        ));
        assert!(
            matches!(r, Err(ConfigError::InvalidModels { .. })),
            "name {bad:?} must be refused"
        );
    }
    // not equal to a custom [gateway] model_name
    let r = load("[gateway]\nmodel_name = \"zed\"\n[models.zed]\nbase_url = \"https://x.example/v1\"\n");
    assert!(matches!(r, Err(ConfigError::InvalidModels { .. })));
    for ok in ["a", "0a", "ollama-local", "m1-x"] {
        load(&format!(
            "[models.\"{ok}\"]\nbase_url = \"https://x.example/v1\"\n"
        ))
        .unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
}

#[test]
fn base_url_rules() {
    for bad in [
        "ftp://x.example/v1",
        "not a url",
        "api.example.com/v1",
        "http://api.example.com/v1",
        "http://192.168.1.5:11434/v1",
        "https://",
    ] {
        let r = load(&format!("[models.m]\nbase_url = \"{bad}\"\n"));
        assert!(
            matches!(r, Err(ConfigError::InvalidModels { .. })),
            "base_url {bad:?} must be refused"
        );
    }
    for ok in [
        "https://api.example.com/v1",
        "http://127.0.0.1:11434/v1",
        "http://localhost:11434/v1",
        "http://[::1]:11434/v1",
    ] {
        load(&format!("[models.m]\nbase_url = \"{ok}\"\n")).unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
}

#[test]
fn a_literal_key_is_refused_and_never_echoed() {
    let m = msg(load(&format!(
        "[models.m]\nbase_url = \"https://x.example/v1\"\nkeys = [\"{CANARY}\"]\n"
    )));
    assert!(m.contains("[models.m]"), "{m}");
    assert!(
        !m.contains(CANARY),
        "the error must not echo the literal key: {m}"
    );
    for bad in ["env:", "dotenv:nofile", "!"] {
        let r = load(&format!(
            "[models.m]\nbase_url = \"https://x.example/v1\"\nkeys = [\"{bad}\"]\n"
        ));
        assert!(matches!(r, Err(ConfigError::InvalidModels { .. })), "{bad}");
    }
}

#[test]
fn profile_models_allowlist_rules() {
    let upstreams = "[models.mistral]\nbase_url = \"https://x.example/v1\"\n";
    let cfg = load_with_profile(
        upstreams,
        "models = [\"mistral/*\", \"mistral/codestral-latest\"]",
    )
    .expect("valid");
    assert_eq!(cfg.profiles["test"].models.len(), 2);
    assert!(
        load_with_profile(upstreams, "").expect("valid").profiles["test"]
            .models
            .is_empty()
    );

    for bad in ["unknown/*", "unknown/x", "mistral/", "mistral", "/x", ""] {
        let r = load_with_profile(upstreams, &format!("models = [\"{bad}\"]"));
        assert!(
            matches!(r, Err(ConfigError::InvalidProfile { .. })),
            "profile model {bad:?} must be refused, got {r:?}"
        );
    }
    // a pattern naming an upstream when none are configured
    let r = load_with_profile("", "models = [\"mistral/*\"]");
    assert!(matches!(r, Err(ConfigError::InvalidProfile { .. })));
}

#[test]
fn pi_provider_and_key_rules() {
    let pi = |body: &str| load(&format!("[agents.pi]\n{body}\n"));

    // ollama (today's behaviour): model optional
    pi("provider = \"ollama\"").expect("ollama without a model");
    pi("").expect("no provider");
    // any other provider needs a model
    let e = msg(pi("provider = \"mistral\""));
    assert!(e.contains("model"), "{e}");
    let cfg = pi("provider = \"mistral\"\nmodel = \"ministral-8b-latest\"\nkey = \"env:MISTRAL_API_KEY\"")
        .expect("valid");
    assert_eq!(cfg.agents["pi"].key.as_deref(), Some("env:MISTRAL_API_KEY"));

    // both key and key_command
    let e = msg(pi("key = \"env:X\"\nkey_command = \"x\""));
    assert!(e.contains("key_command") && e.contains("key"), "{e}");
    // a literal key in `key` is refused and not echoed
    let e = msg(pi(&format!("key = \"{CANARY}\"")));
    assert!(!e.contains(CANARY), "{e}");
    assert!(e.contains("agents.pi"), "{e}");
}

#[test]
fn key_command_is_the_same_as_a_bang_key() {
    use gateway::keys::KeySource;
    let a = load("[agents.pi]\nkey_command = \"node k.js\"\n").expect("valid");
    let b = load("[agents.pi]\nkey = \"!node k.js\"\n").expect("valid");
    let sa = a.agents["pi"].key_source().expect("parse");
    let sb = b.agents["pi"].key_source().expect("parse");
    assert_eq!(sa, sb);
    assert_eq!(sa, Some(KeySource::Command("node k.js".into())));
    let none = load("[agents.pi]\n").expect("valid");
    assert_eq!(none.agents["pi"].key_source().expect("parse"), None);
}

#[test]
fn agy_and_claude_refuse_key() {
    for agent in ["agy", "claude"] {
        let e = msg(load(&format!("[agents.{agent}]\nkey = \"env:X\"\n")));
        assert!(e.contains(agent), "{e}");
    }
}

#[test]
fn init_template_has_commented_upstream_examples_and_still_loads() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("gateway.toml");
    Command::cargo_bin("gateway")
        .expect("bin")
        .args(["init", "--config", path.to_str().expect("utf8")])
        .assert()
        .success();
    let text = fs::read_to_string(&path).expect("read");
    for needle in [
        "# [models.mistral]",
        "# [models.gemini]",
        "# [models.openrouter]",
        "# [models.ollama]",
        "https://ollama.com/v1",
        "# [models.ollama-local]",
        "http://127.0.0.1:11434/v1",
        "# models = [\"mistral/*\"]",
        "generativelanguage.googleapis.com/v1beta/openai",
    ] {
        assert!(text.contains(needle), "template lacks {needle:?}");
    }
    let cfg = Config::load_from_path(&path).expect("template loads");
    assert!(cfg.models.is_empty(), "examples are commented out");
}

#[test]
fn check_lists_upstreams_resolves_keys_and_prints_no_key() {
    let dir = tempfile::tempdir().expect("temp dir");
    let env_file = dir.path().join("keys.env");
    fs::write(&env_file, format!("export GOOD=\"{CANARY}\"\nEMPTY=\n")).expect("write env file");
    let env_path = env_file.to_str().expect("utf8").replace('\\', "/");
    let cfg_path = dir.path().join("gateway.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"
[models.mistral]
base_url = "https://api.mistral.ai/v1"
keys = ["dotenv:{env_path}#GOOD", "dotenv:{env_path}#EMPTY", "dotenv:{env_path}#ABSENT", "env:P5_CANARY_VAR", "env:P5_UNSET_VAR"]

[models.ollama-local]
base_url = "http://127.0.0.1:11434/v1"

[profiles.test]
token = "{TOKEN}"
models = ["mistral/*"]
"#
        ),
    )
    .expect("write config");

    let out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "check",
            "--config",
            cfg_path.to_str().expect("utf8"),
            "--data-dir",
            dir.path().join("data").to_str().expect("utf8"),
        ])
        .env("P5_CANARY_VAR", CANARY)
        .env_remove("P5_UNSET_VAR")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).expect("utf8");
    let stderr = String::from_utf8(out.get_output().stderr.clone()).expect("utf8");

    assert!(
        !stdout.contains(CANARY) && !stderr.contains(CANARY),
        "check printed a key"
    );
    assert!(stdout.contains("upstream 'mistral'"), "{stdout}");
    assert!(stdout.contains("api.mistral.ai"), "{stdout}");
    assert!(!stdout.contains("/v1"), "only the host is shown: {stdout}");
    assert!(
        stdout.contains("5 keys (dotenv, dotenv, dotenv, env, env)"),
        "{stdout}"
    );
    assert!(stdout.contains("key 1 (dotenv): ok"), "{stdout}");
    assert!(
        stdout.contains("key 2 (dotenv): key source dotenv 'EMPTY': value is empty"),
        "{stdout}"
    );
    assert!(
        stdout.contains("key 3 (dotenv): key source dotenv 'ABSENT': name not found in the file"),
        "{stdout}"
    );
    assert!(stdout.contains("key 4 (env): ok"), "{stdout}");
    assert!(
        stdout.contains("key 5 (env): key source env 'P5_UNSET_VAR': variable is not set"),
        "{stdout}"
    );
    assert!(stdout.contains("upstream 'ollama-local'"), "{stdout}");
    assert!(stdout.contains("127.0.0.1"), "{stdout}");
    assert!(stdout.contains("no keys"), "{stdout}");
}

// ---------------------------------------------------------------- S3: [chains.<name>]

const UPSTREAMS: &str = "[models.openrouter]\nbase_url = \"https://openrouter.ai/api/v1\"\n[models.mistral]\nbase_url = \"https://api.mistral.ai/v1\"\n[models.gemini]\nbase_url = \"https://generativelanguage.googleapis.com/v1beta/openai\"\n";
const FREE: &str = "[chains.free]\nmodels = [\"openrouter/openrouter/free\", \"mistral/ministral-8b-latest\", \"gemini/gemini-3.1-flash-lite\"]\n";

#[test]
fn chain_parses_with_default_cooldown() {
    let cfg = load_with_profile(
        &format!("{UPSTREAMS}{FREE}"),
        "models = [\"free\", \"openrouter/*\", \"mistral/*\", \"gemini/*\"]",
    )
    .expect("valid");
    let c = &cfg.chains["free"];
    assert_eq!(c.models.len(), 3);
    assert_eq!(c.cooldown_seconds, 60);
    let cfg = load(&format!(
        "{UPSTREAMS}[chains.free]\nmodels = [\"mistral/a\"]\ncooldown_seconds = 5\n"
    ))
    .expect("valid");
    assert_eq!(cfg.chains["free"].cooldown_seconds, 5);
    assert!(load("").expect("valid").chains.is_empty());
}

#[test]
fn chain_config_errors() {
    let chain = |extra: &str| load(&format!("{UPSTREAMS}{extra}"));
    let is_chain_err = |r: Result<Config, ConfigError>| matches!(r, Err(ConfigError::InvalidChain { .. }));

    // name rules
    for bad in ["Free", "-x", "a_b"] {
        assert!(
            is_chain_err(chain(&format!("[chains.\"{bad}\"]\nmodels = [\"mistral/a\"]\n"))),
            "{bad}"
        );
    }
    assert!(
        is_chain_err(chain("[chains.orion]\nmodels = [\"mistral/a\"]\n")),
        "model_name"
    );
    assert!(
        is_chain_err(chain("[chains.mistral]\nmodels = [\"gemini/a\"]\n")),
        "upstream name"
    );
    // an alias key of any profile
    let r = load_with_profile(
        &format!("{UPSTREAMS}[chains.fast]\nmodels = [\"mistral/a\"]\n"),
        "[profiles.test.aliases]\nfast = \"orion\"",
    );
    assert!(
        matches!(r, Err(ConfigError::InvalidChain { .. })),
        "alias key: {r:?}"
    );
    // entries: 1-8
    assert!(is_chain_err(chain("[chains.x]\nmodels = []\n")));
    let nine = ["\"mistral/a\""; 9].join(", ");
    assert!(is_chain_err(chain(&format!("[chains.x]\nmodels = [{nine}]\n"))));
    let eight = ["\"mistral/a\""; 8].join(", ");
    chain(&format!("[chains.x]\nmodels = [{eight}]\n")).expect("8 entries are fine");
    // entry shape, unknown upstream, a chain as an entry
    for bad in ["mistral", "mistral/", "nope/x", "/x", "other"] {
        assert!(
            is_chain_err(chain(&format!("[chains.x]\nmodels = [\"{bad}\"]\n"))),
            "entry {bad:?}"
        );
    }
    assert!(is_chain_err(chain(
        "[chains.a]\nmodels = [\"mistral/a\"]\n[chains.b]\nmodels = [\"a\"]\n"
    )));
    assert!(is_chain_err(chain(
        "[chains.x]\nmodels = [\"mistral/a\"]\ncooldown_seconds = 0\n"
    )));
}

#[test]
fn a_profile_reaching_a_chain_must_allow_every_entry() {
    let models = format!("{UPSTREAMS}{FREE}");
    // missing gemini
    let r = load_with_profile(&models, "models = [\"free\", \"openrouter/*\", \"mistral/*\"]");
    assert!(matches!(r, Err(ConfigError::InvalidProfile { .. })), "{r:?}");
    // an exact entry id works
    load_with_profile(
        &models,
        "models = [\"free\", \"openrouter/openrouter/free\", \"mistral/ministral-8b-latest\", \"gemini/*\"]",
    )
    .expect("exact ids allow the entries");
    // a profile that does not list the chain needs nothing
    load_with_profile(&models, "models = [\"mistral/*\"]").expect("valid");
    // a name that is neither a chain nor an upstream pattern
    let r = load_with_profile(&models, "models = [\"fre\"]");
    assert!(matches!(r, Err(ConfigError::InvalidProfile { .. })));
}

#[test]
fn init_template_documents_the_chain_and_its_limit() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("gateway.toml");
    Command::cargo_bin("gateway")
        .expect("bin")
        .args(["init", "--config", path.to_str().expect("utf8")])
        .assert()
        .success();
    let text = fs::read_to_string(&path).expect("read");
    for needle in ["# [chains.free]", "cooldown_seconds = 60", "Gemini", "tool-call"] {
        assert!(text.contains(needle), "template lacks {needle:?}");
    }
    Config::load_from_path(&path).expect("template loads");
}
