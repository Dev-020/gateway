//! #028 S1: `[subscriptions.<name>]`, `profile.subscriptions`, chain refusal, and `init` template.

use assert_cmd::Command;
use gateway::config::{Config, ConfigError, ProfileConfig, SubscriptionKind, ThinkingOutputMode};
use std::fs;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

fn load(body: &str) -> Result<Config, ConfigError> {
    Config::load_from_str(&format!("{body}\n[profiles.test]\ntoken = \"{TOKEN}\"\n"))
}

fn load_with_profile(head: &str, profile_extra: &str) -> Result<Config, ConfigError> {
    Config::load_from_str(&format!(
        "{head}\n[profiles.test]\ntoken = \"{TOKEN}\"\n{profile_extra}\n"
    ))
}

#[test]
fn subscription_parses_with_defaults_and_options() {
    let cfg = load(
        r#"
[subscriptions.anthropic]
type = "anthropic"

[subscriptions.work-claude]
type = "anthropic"
models = ["claude-sonnet-5-5", "claude-opus-5-5"]
thinking = "omit"
"#,
    )
    .expect("valid");

    let a = &cfg.subscriptions["anthropic"];
    assert_eq!(a.kind, SubscriptionKind::Anthropic);
    assert_eq!(a.models, None);
    assert_eq!(a.thinking, ThinkingOutputMode::Expose);

    let b = &cfg.subscriptions["work-claude"];
    assert_eq!(b.kind, SubscriptionKind::Anthropic);
    assert_eq!(
        b.models.as_deref(),
        Some(&["claude-sonnet-5-5".to_string(), "claude-opus-5-5".to_string()][..])
    );
    assert_eq!(b.thinking, ThinkingOutputMode::Omit);
}

#[test]
fn subscription_unknown_keys_and_bad_values_are_refused() {
    let bad_cases = [
        "[subscriptions.a]\ntype = \"anthropic\"\ntoken_file = \"/tmp/x.json\"\n",
        "[subscriptions.a]\ntype = \"anthropic\"\nunknown_key = true\n",
        "[subscriptions.a]\ntype = \"unknown\"\n",
        "[subscriptions.a]\ntype = \"anthropic\"\nthinking = \"disabled\"\n",
        "[subscriptions.a]\ntype = \"anthropic\"\nmodels = [\"\"]\n",
        "[subscriptions.a]\ntype = \"anthropic\"\nmodels = [\"  \"]\n",
    ];
    for case in bad_cases {
        assert!(load(case).is_err(), "expected error for:\n{case}");
    }
}

#[test]
fn subscription_name_rules_and_reserved_names() {
    for ok in ["a", "0a", "anthropic", "claude-max-1"] {
        load(&format!("[subscriptions.\"{ok}\"]\ntype = \"anthropic\"\n"))
            .unwrap_or_else(|e| panic!("name {ok:?} should pass: {e}"));
    }

    let bad_syntax = ["Anthropic", "-sub", "my_sub", "a.b", ""];
    for bad in bad_syntax {
        let r = load(&format!("[subscriptions.\"{bad}\"]\ntype = \"anthropic\"\n"));
        assert!(
            matches!(r, Err(ConfigError::InvalidSubscription { .. })),
            "name {bad:?} must be refused, got {r:?}"
        );
    }

    let reserved = [
        "con", "nul", "aux", "prn", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8", "com9",
        "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
    ];
    for bad in reserved {
        let r = load(&format!("[subscriptions.\"{bad}\"]\ntype = \"anthropic\"\n"));
        assert!(
            matches!(r, Err(ConfigError::InvalidSubscription { .. })),
            "reserved name {bad:?} must be refused, got {r:?}"
        );
    }
}

#[test]
fn subscription_names_must_be_distinct_from_models_chains_agents_and_gateway_model_name() {
    // Collides with default [gateway] model_name ("orion")
    let r = load("[subscriptions.orion]\ntype = \"anthropic\"\n");
    assert!(matches!(r, Err(ConfigError::InvalidSubscription { .. })));

    // Collides with custom [gateway] model_name
    let r = load("[gateway]\nmodel_name = \"zed\"\n[subscriptions.zed]\ntype = \"anthropic\"\n");
    assert!(matches!(r, Err(ConfigError::InvalidSubscription { .. })));

    // Collides with [models.*]
    let r = load(
        "[models.shared]\nbase_url = \"https://example.com/v1\"\n[subscriptions.shared]\ntype = \"anthropic\"\n",
    );
    assert!(matches!(r, Err(ConfigError::InvalidSubscription { .. })));

    // Collides with [chains.*]
    let r = load(
        "[models.up]\nbase_url = \"https://example.com/v1\"\n[chains.shared]\nmodels = [\"up/m\"]\n[subscriptions.shared]\ntype = \"anthropic\"\n",
    );
    assert!(matches!(r, Err(ConfigError::InvalidSubscription { .. })));

    // Collides with [agents.*]
    let r = load("[agents.claude]\n[subscriptions.claude]\ntype = \"anthropic\"\n");
    assert!(matches!(r, Err(ConfigError::InvalidSubscription { .. })));
}

#[test]
fn chain_naming_a_subscription_requires_per_backend_allowlist() {
    let base = "[subscriptions.anthropic]\ntype = \"anthropic\"\n[models.openrouter]\nbase_url = \"https://openrouter.ai/api/v1\"\n[chains.mix]\nmodels = [\"anthropic/claude-sonnet-5-5\", \"openrouter/free\"]\n[chains.subonly]\nmodels = [\"anthropic/claude-sonnet-5-5\"]\n";

    // Chain entries alone load cleanly without profile listing them.
    load(base).expect("mixed and subscription-only chains load");

    // Profile listing the chain must allow each entry in its own list:
    // missing subscription allowlist -> rejected.
    let missing_sub = load_with_profile(base, "models = [\"mix\", \"openrouter/*\"]");
    assert!(
        matches!(missing_sub, Err(ConfigError::InvalidProfile { .. })),
        "expected InvalidProfile when subscription entry not allowed: {missing_sub:?}"
    );

    // Putting anthropic/* in profile.models instead of profile.subscriptions -> rejected.
    let wrong_list = load_with_profile(base, "models = [\"mix\", \"openrouter/*\", \"anthropic/*\"]");
    assert!(
        matches!(wrong_list, Err(ConfigError::InvalidProfile { .. })),
        "expected InvalidProfile when anthropic/* is in models: {wrong_list:?}"
    );

    // Missing passthrough allowlist -> rejected.
    let missing_model = load_with_profile(base, "models = [\"mix\"]\nsubscriptions = [\"anthropic/*\"]");
    assert!(
        matches!(missing_model, Err(ConfigError::InvalidProfile { .. })),
        "expected InvalidProfile when passthrough entry not allowed: {missing_model:?}"
    );

    // Both allowed -> accepted.
    load_with_profile(
        base,
        "models = [\"mix\", \"openrouter/*\"]\nsubscriptions = [\"anthropic/*\"]",
    )
    .expect("mixed chain allowed when both lists allow their entries");

    // Subscription-only chain with no [models.*] at all -> accepted.
    let sub_only = "[subscriptions.anthropic]\ntype = \"anthropic\"\n[chains.subonly]\nmodels = [\"anthropic/claude-sonnet-5-5\"]\n";
    load_with_profile(
        sub_only,
        "models = [\"subonly\"]\nsubscriptions = [\"anthropic/claude-sonnet-5-5\"]",
    )
    .expect("subscription-only chain with no [models.*] works");
}

#[test]
fn profile_subscriptions_allowlist_and_matching() {
    let subs = "[subscriptions.anthropic]\ntype = \"anthropic\"\n[models.mistral]\nbase_url = \"https://x.example/v1\"\n";
    let cfg = load_with_profile(
        subs,
        "subscriptions = [\"anthropic/*\", \"anthropic/claude-sonnet-5-5\"]",
    )
    .expect("valid");
    assert_eq!(cfg.profiles["test"].subscriptions.len(), 2);

    for bad in [
        "unknown/*",
        "unknown/x",
        "anthropic/",
        "anthropic",
        "/x",
        "",
        "mistral/*",
    ] {
        let r = load_with_profile(subs, &format!("subscriptions = [\"{bad}\"]"));
        assert!(
            matches!(r, Err(ConfigError::InvalidProfile { .. })),
            "profile subscriptions {bad:?} must be refused, got {r:?}"
        );
    }

    // [subscriptions.*] is not allowed in profile.models
    let r = load_with_profile(subs, "models = [\"anthropic/*\"]");
    assert!(matches!(r, Err(ConfigError::InvalidProfile { .. })));

    // allows_subscription mirrors allows_model
    let p = ProfileConfig {
        subscriptions: vec!["anthropic/*".into(), "work/claude-sonnet-5-5".into()],
        ..ProfileConfig::default()
    };
    assert!(p.allows_subscription("anthropic/claude-sonnet-5-5"));
    assert!(p.allows_subscription("anthropic/a/b"));
    assert!(!p.allows_subscription("anthropic/"));
    assert!(p.allows_subscription("work/claude-sonnet-5-5"));
    assert!(!p.allows_subscription("work/claude-opus-5-5"));
    assert!(!p.allows_subscription("anthropic-other/x"));
    assert!(!ProfileConfig::default().allows_subscription("anthropic/x"));
}

#[test]
fn init_template_has_commented_subscription_example_and_loads() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("gateway.toml");
    Command::cargo_bin("gateway")
        .expect("bin")
        .args(["init", "--config", path.to_str().expect("utf8")])
        .assert()
        .success();

    let text = fs::read_to_string(&path).expect("read");
    for needle in [
        "# [subscriptions.anthropic]",
        "# type = \"anthropic\"",
        "# thinking = \"expose\"",
        "# subscriptions = [\"anthropic/*\"]",
        "gateway sub login anthropic",
    ] {
        assert!(text.contains(needle), "template lacks {needle:?}");
    }

    let cfg = Config::load_from_path(&path).expect("template loads");
    assert!(cfg.subscriptions.is_empty(), "example is commented out");
}

#[test]
fn orion_aliases_cannot_point_to_subscriptions_but_can_point_to_passthrough() {
    let base = r#"
[models.openrouter]
base_url = "https://openrouter.ai/api/v1"
[subscriptions.anthropic]
type = "anthropic"
[chains.ptonly]
models = ["openrouter/free"]
[chains.mix]
models = ["anthropic/claude-sonnet-5-5", "openrouter/free"]
"#;

    for bad_alias in [
        r#"aliases = { "orion" = "anthropic/claude-sonnet-5-5" }"#,
        r#"aliases = { "orion/fake" = "anthropic/claude-sonnet-5-5" }"#,
        r#"aliases = { "orion" = "mix" }"#,
    ] {
        let r = load_with_profile(
            base,
            &format!("models = [\"mix\", \"openrouter/*\"]\nsubscriptions = [\"anthropic/*\"]\n{bad_alias}"),
        );
        assert!(
            matches!(r, Err(ConfigError::InvalidProfile { .. })),
            "expected InvalidProfile for {bad_alias}, got {r:?}"
        );
    }

    // Custom [gateway] model_name is also protected.
    let custom_gw = format!(
        "[gateway]\nmodel_name = \"zed\"\n{base}\n[profiles.test]\ntoken = \"{TOKEN}\"\naliases = {{ \"zed\" = \"anthropic/claude-sonnet-5-5\" }}\n"
    );
    assert!(matches!(
        Config::load_from_str(&custom_gw),
        Err(ConfigError::InvalidProfile { .. })
    ));

    // Existing behavior: aliasing `orion` to passthrough model or passthrough-only chain stays valid.
    load_with_profile(
        base,
        "models = [\"ptonly\", \"openrouter/*\"]\naliases = { \"orion\" = \"openrouter/free\" }",
    )
    .expect("orion alias to passthrough model stays valid");
    load_with_profile(
        base,
        "models = [\"ptonly\", \"openrouter/*\"]\naliases = { \"orion\" = \"ptonly\" }",
    )
    .expect("orion alias to passthrough-only chain stays valid");
}

#[test]
fn antigravity_kind_parses_with_models_and_ignored_thinking() {
    let cfg = load(
        r#"
[subscriptions.antigravity]
type = "antigravity"

[subscriptions.antigravity-free]
type = "antigravity"
models = ["gemini-3-flash", "gemini-4-hydrogen-low"]
thinking = "omit"
"#,
    )
    .expect("antigravity entries load");

    let main = &cfg.subscriptions["antigravity"];
    assert_eq!(main.kind, SubscriptionKind::Antigravity);
    assert_eq!(main.models, None);
    assert_eq!(main.thinking, ThinkingOutputMode::Expose);

    let free = &cfg.subscriptions["antigravity-free"];
    assert_eq!(free.kind, SubscriptionKind::Antigravity);
    assert_eq!(
        free.models.as_deref(),
        Some(&["gemini-3-flash".to_string(), "gemini-4-hydrogen-low".to_string()][..])
    );
    assert_eq!(free.thinking, ThinkingOutputMode::Omit);
}
