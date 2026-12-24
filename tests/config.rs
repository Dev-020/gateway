use gateway::config::{Config, ConfigError, ConversationKeyMode, DefaultWorkspace};
use gateway::policy::PolicyLevel;

#[test]
fn rejects_non_loopback_host_in_config_ported_from_bridge() {
    // Ported from zephium-bridge test/openai.test.ts:149:
    // 'rejects non-loopback host in config'
    let toml_0000 = r#"
[server]
bind = "0.0.0.0"
port = 8791

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let res = Config::load_from_str(toml_0000);
    assert!(matches!(res, Err(ConfigError::NonLoopbackBind(_))));

    let toml_lan = r#"
[server]
bind = "192.168.1.5"
port = 8791

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let res = Config::load_from_str(toml_lan);
    assert!(matches!(res, Err(ConfigError::NonLoopbackBind(_))));

    let toml_public = r#"
[server]
bind = "example.com"
port = 8791

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let res = Config::load_from_str(toml_public);
    assert!(matches!(res, Err(ConfigError::NonLoopbackBind(_))));

    // Loopback hosts must be accepted: 127.0.0.1, localhost, ::1, [::1]
    for loopback in ["127.0.0.1", "localhost", "::1", "[::1]"] {
        let toml_valid = format!(
            r#"
[server]
bind = "{loopback}"
port = 8791

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#
        );
        let config = Config::load_from_str(&toml_valid).expect("loopback host should be accepted");
        assert_eq!(config.server.bind, loopback);
    }
}

#[test]
fn bind_ip_parses_localhost_and_bracketed_ipv6() {
    use gateway::config::{bind_ip, is_loopback};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    assert_eq!(bind_ip("127.0.0.1"), Some(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    assert_eq!(bind_ip("localhost"), Some(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    assert_eq!(bind_ip("LocalHost"), Some(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    assert_eq!(bind_ip("::1"), Some(IpAddr::V6(Ipv6Addr::LOCALHOST)));
    assert_eq!(bind_ip("[::1]"), Some(IpAddr::V6(Ipv6Addr::LOCALHOST)));
    assert_eq!(bind_ip("0.0.0.0"), Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
    assert!(!is_loopback("0.0.0.0"));
    assert_eq!(bind_ip("example.com"), None);
    assert!(!is_loopback("example.com"));
}

#[test]
fn tokens_must_be_at_least_32_bytes() {
    let toml_short = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "too-short-token"
"#;
    let res = Config::load_from_str(toml_short);
    assert!(matches!(res, Err(ConfigError::TokenTooShort { .. })));

    let toml_exact_32 = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "12345678901234567890123456789012"
"#;
    let res = Config::load_from_str(toml_exact_32);
    assert!(res.is_ok(), "32-byte token should be accepted");
}

#[test]
fn duplicate_tokens_are_rejected() {
    let toml_dup = r#"
[server]
bind = "127.0.0.1"

[profiles.p1]
token = "0123456789abcdef0123456789abcdef"

[profiles.p2]
token = "0123456789abcdef0123456789abcdef"
"#;
    let res = Config::load_from_str(toml_dup);
    assert!(matches!(res, Err(ConfigError::DuplicateToken)));

    let toml_unique = r#"
[server]
bind = "127.0.0.1"

[profiles.p1]
token = "0123456789abcdef0123456789abcdef1"

[profiles.p2]
token = "0123456789abcdef0123456789abcdef2"
"#;
    let res = Config::load_from_str(toml_unique);
    assert!(res.is_ok(), "unique tokens should be accepted");
}

#[test]
fn allowed_agents_names_claude_without_agents_section_is_rejected() {
    let toml = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["claude"]
"#;
    let res = Config::load_from_str(toml);
    assert!(
        matches!(res, Err(ConfigError::InvalidProfile { ref profile, ref message })
            if profile == "test" && message.contains("claude") && message.contains("no usable entry")),
        "expected error naming profile and agent, got: {res:?}"
    );
}

#[test]
fn unknown_keys_are_accepted_and_ignored() {
    let toml_unknown = r#"
[server]
bind = "127.0.0.1"
port = 8791
extra_server_key = 12345
max_resident_agents = 5

[custom_top_level_section]
foo = "bar"

[profiles.zephium]
token = "0123456789abcdef0123456789abcdef"
unknown_profile_key = true
tool_policy = "read-only"
"#;
    let res = Config::load_from_str(toml_unknown);
    assert!(res.is_ok(), "unknown keys should be accepted and ignored");
    let config = res.unwrap();
    assert_eq!(config.server.port, 8791);
    assert!(config.profiles.contains_key("zephium"));
}

#[test]
fn plan_foundation_sketch_parses() {
    // The original design sketch, with a valid >= 32 byte token:
    let sketch = r#"
[server]
bind = "127.0.0.1"
port = 8791
body_limit_mb = 32
max_resident_agents = 5             # any kind (Q6)
slot_wait_seconds = 60              # when all 5 are mid-turn
evict_prefer_idle_seconds = 120     # eviction prefers a process idle this long, but may take any Idle one
idle_stop_seconds = 1800

[agents.pi]
command = "pi"                       # launched as `node <pi>/dist/bundle/cli.js`, see §4.5
transport = "pi-rpc"
profile_dir = "%LOCALAPPDATA%/gateway/engines/pi"
provider = "ollama"
model = "gemma4:31b-cloud"
key_command = "%LOCALAPPDATA%/gateway/bin/get_ollama_key.js"   # the gateway's own copy, see §2
capabilities = { vision = true, context_tokens = 128000 }
confines_paths = false               # #001: --tools doesn't confine; read-only → --no-tools
recycle_after_turns = 10
load_profile_extensions = false      # true: passes --no-approve, loading installed extensions/packages in profile
extensions = []                      # list of extensions to load via explicit -e <source> (e.g. ["npm:pi-antigravity"])

[agents.claude]
command = "claude"
transport = "claude-stream-json"
profile_dir = "%LOCALAPPDATA%/gateway/engines/claude"
model = "claude-sonnet-5-5"
capabilities = { vision = true, context_tokens = 200000 }

[agents.agy]
command = "agy"
transport = "acp"                    # `agy acp`
profile_dir = "%LOCALAPPDATA%/gateway/engines/agy"
model = "gemini-3.8-flash-medium"
capabilities = { vision = false, context_tokens = 128000 }

[models.ollama]
base_url = "https://ollama.com/v1"
keys = ["!node %LOCALAPPDATA%/gateway/bin/get_ollama_key.js"]   # the gateway's own copy (§2), or literal keys; never logged

[profiles.zephium]
token = "0123456789abcdef0123456789abcdef"
default_agent = "pi"
allowed_agents = ["pi", "claude", "agy"]
tool_policy = "read-only"            # none | read-only | all | unrestricted (opt-in, see §4.5)
conversation_key = "hash"            # hash | header:<name> | user-field
deadline_seconds = 1140              # per request (Zephium's 20 min is per call); at the deadline: cancel, then an error chunk
keepalive_seconds = 20               # comment text must not start with "zephium"
stream_default = true
workspace_dirs = []                  # e.g. ["C:/work/some-project"]; first = cwd
default_workspace = "empty"          # empty | gateway (the cwd `gateway serve` starts in); used when workspace_dirs is empty
pi_extensions = []                      # optional per-profile Pi extensions (passed to SessionSpec)
aliases = { "claude-code-bridge" = "orion" }
models = ["ollama/*"]
"#;

    let res = Config::load_from_str(sketch);
    assert!(
        res.is_ok(),
        "the plan's full §4.1 sketch must parse and validate successfully"
    );
    let cfg = res.unwrap();
    assert_eq!(cfg.server.bind, "127.0.0.1");
    assert_eq!(cfg.server.port, 8791);
    assert_eq!(cfg.server.body_limit_mb, 32);

    let zephium = cfg.profiles.get("zephium").expect("zephium profile present");
    assert_eq!(zephium.allowed_agents, vec!["pi", "claude", "agy"]);
    assert_eq!(zephium.keepalive_seconds, 20);
    assert!(zephium.stream_default);
    assert_eq!(
        zephium.aliases.get("claude-code-bridge").map(String::as_str),
        Some("orion")
    );
    // The P2 keys of the sketch.
    assert_eq!(cfg.server.max_resident_agents, 5);
    assert_eq!(cfg.server.slot_wait_seconds, 60);
    assert_eq!(cfg.server.evict_prefer_idle_seconds, 120);
    assert_eq!(cfg.server.idle_stop_seconds, 1800);
    assert_eq!(zephium.default_agent.as_deref(), Some("pi"));
    assert_eq!(zephium.tool_policy, PolicyLevel::ReadOnly);
    let pi_agent = cfg.agents.get("pi").expect("pi agent present");
    assert!(!pi_agent.load_profile_extensions);
    assert!(pi_agent.extensions.is_empty());
    assert!(zephium.pi_extensions.is_empty());
    assert_eq!(zephium.conversation_key, ConversationKeyMode::Hash);
    assert_eq!(zephium.deadline_seconds, 1140);
    assert!(zephium.workspace_dirs.is_empty());
    assert_eq!(zephium.default_workspace, DefaultWorkspace::Empty);
}

#[test]
fn toml_parse_error_redacts_tokens() {
    let secret_token = "super-secret-token-123456789012345678";
    let bad_toml = format!(
        r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "{secret_token}" = bad_syntax
"#
    );
    let err = Config::load_from_str(&bad_toml).unwrap_err();
    let err_msg = err.to_string();
    assert!(
        !err_msg.contains(secret_token),
        "TOML error must not contain raw token: {err_msg}"
    );
    assert!(
        err_msg.contains("at line"),
        "Error must contain line info: {err_msg}"
    );
}

#[test]
fn zero_keepalive_is_rejected() {
    let toml_zero_sec = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
keepalive_seconds = 0
"#;
    let res = Config::load_from_str(toml_zero_sec);
    assert!(matches!(res, Err(ConfigError::InvalidKeepalive { .. })));

    let toml_zero_ms = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
keepalive_ms = 0
"#;
    let res_ms = Config::load_from_str(toml_zero_ms);
    assert!(matches!(res_ms, Err(ConfigError::InvalidKeepalive { .. })));
}

// ---------------------------------------------------------------------------------------------
// P2 (#004 S1, decision 3): the new keys, their defaults and their rejected values.
// ---------------------------------------------------------------------------------------------

const TOKEN_A: &str = "0123456789abcdef0123456789abcdef";

/// A one-profile config with `extra_server` lines under `[server]` and `extra_profile` lines
/// under the profile.
fn cfg_with(extra_server: &str, extra_profile: &str) -> String {
    format!(
        "[server]\nbind = \"127.0.0.1\"\n{extra_server}\n\n[profiles.test]\ntoken = \"{TOKEN_A}\"\n{extra_profile}\n"
    )
}

/// A path for TOML, with forward slashes so no escaping is needed.
fn toml_path(p: &std::path::Path) -> String {
    p.display().to_string().replace('\\', "/")
}

#[test]
fn a_p1_config_file_still_loads_with_every_new_default() {
    // The shape `gateway init` wrote in P1 (v0.1.0), keys and values verbatim.
    let p1 = r#"
[server]
bind = "127.0.0.1"
port = 8791
body_limit_mb = 32

[profiles.cli]
token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
allowed_agents = ["fake"]
keepalive_seconds = 20
stream_default = true

[profiles.cli.aliases]

[profiles.zephium]
token = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
allowed_agents = ["fake"]
keepalive_seconds = 20
stream_default = true

[profiles.zephium.aliases]
claude-code-bridge = "orion"
"#;
    let cfg = Config::load_from_str(p1).expect("a P1 config must still load");

    assert_eq!(cfg.gateway.model_name, "orion");
    assert_eq!(cfg.server.max_resident_agents, 5);
    assert_eq!(cfg.server.slot_wait_seconds, 60);
    assert_eq!(cfg.server.evict_prefer_idle_seconds, 120);
    assert_eq!(cfg.server.idle_stop_seconds, 1800);
    assert_eq!(cfg.server.conversation_idle_seconds, 1800);
    assert_eq!(cfg.server.start_timeout_seconds, 60);
    assert_eq!(cfg.server.cancel_grace_seconds, 5);

    for name in ["cli", "zephium"] {
        let p = &cfg.profiles[name];
        assert_eq!(p.default_agent, None, "{name}");
        assert_eq!(p.effective_default_agent(), Some("fake"), "{name}");
        assert_eq!(
            p.tool_policy,
            PolicyLevel::None,
            "{name}: the default policy is none"
        );
        assert_eq!(p.conversation_key, ConversationKeyMode::Hash, "{name}");
        assert_eq!(p.deadline_seconds, 1140, "{name}");
        assert!(p.workspace_dirs.is_empty(), "{name}");
        assert_eq!(p.default_workspace, DefaultWorkspace::Empty, "{name}");
    }
}

#[test]
fn model_name_accepts_its_alphabet_and_rejects_the_rest() {
    for ok in ["orion", "nova", "Nova-2.5_x", "a"] {
        let toml = format!("[gateway]\nmodel_name = \"{ok}\"\n\n{}", cfg_with("", ""));
        let cfg = Config::load_from_str(&toml).unwrap_or_else(|e| panic!("'{ok}' must be accepted: {e}"));
        assert_eq!(cfg.gateway.model_name, ok);
    }
    for bad in ["", "orion/claude", "has space", "ünï", "a:b", "a\\\\b"] {
        let toml = format!("[gateway]\nmodel_name = \"{bad}\"\n\n{}", cfg_with("", ""));
        let res = Config::load_from_str(&toml);
        assert!(
            matches!(res, Err(ConfigError::InvalidModelName(_))),
            "'{bad}' must be rejected, got {res:?}"
        );
    }
}

#[test]
fn server_limits_reject_zero_and_out_of_range() {
    for key in [
        "slot_wait_seconds",
        "evict_prefer_idle_seconds",
        "idle_stop_seconds",
        "conversation_idle_seconds",
        "start_timeout_seconds",
        "cancel_grace_seconds",
    ] {
        let res = Config::load_from_str(&cfg_with(&format!("{key} = 0"), ""));
        assert!(
            matches!(res, Err(ConfigError::InvalidServer { key: k, .. }) if k == key),
            "{key} = 0 must be rejected, got {res:?}"
        );
        let cfg = Config::load_from_str(&cfg_with(&format!("{key} = 1"), "")).expect("1 is the minimum");
        assert!(format!("{:?}", cfg.server).contains(&format!("{key}: 1")));
    }
    for bad in [0, 33] {
        let res = Config::load_from_str(&cfg_with(&format!("max_resident_agents = {bad}"), ""));
        assert!(
            matches!(
                res,
                Err(ConfigError::InvalidServer {
                    key: "max_resident_agents",
                    ..
                })
            ),
            "max_resident_agents = {bad} must be rejected, got {res:?}"
        );
    }
    for ok in [1, 32] {
        let cfg =
            Config::load_from_str(&cfg_with(&format!("max_resident_agents = {ok}"), "")).expect("in range");
        assert_eq!(cfg.server.max_resident_agents, ok);
    }
    // A negative value is a TOML type error.
    let res = Config::load_from_str(&cfg_with("slot_wait_seconds = -1", ""));
    assert!(matches!(res, Err(ConfigError::Toml(_))));
}

#[test]
fn tool_policy_values() {
    for (text, level) in [
        ("none", PolicyLevel::None),
        ("read-only", PolicyLevel::ReadOnly),
        ("all", PolicyLevel::All),
        ("unrestricted", PolicyLevel::Unrestricted),
    ] {
        let cfg = Config::load_from_str(&cfg_with("", &format!("tool_policy = \"{text}\""))).expect(text);
        assert_eq!(cfg.profiles["test"].tool_policy, level);
    }
    for bad in ["read_only", "ALL", "full", ""] {
        let res = Config::load_from_str(&cfg_with("", &format!("tool_policy = \"{bad}\"")));
        assert!(
            matches!(res, Err(ConfigError::Toml(_))),
            "'{bad}' must be rejected, got {res:?}"
        );
    }
}

#[test]
fn conversation_key_values() {
    for (text, mode) in [
        ("hash", ConversationKeyMode::Hash),
        ("user-field", ConversationKeyMode::UserField),
        (
            "header:x-conversation-id",
            ConversationKeyMode::Header("x-conversation-id".into()),
        ),
        ("header:X-Run", ConversationKeyMode::Header("x-run".into())),
    ] {
        let cfg =
            Config::load_from_str(&cfg_with("", &format!("conversation_key = \"{text}\""))).expect(text);
        assert_eq!(cfg.profiles["test"].conversation_key, mode);
    }
    for bad in [
        "header:",
        "header:bad name",
        "header:a/b",
        "header",
        "user",
        "Hash",
        "",
    ] {
        let res = Config::load_from_str(&cfg_with("", &format!("conversation_key = \"{bad}\"")));
        assert!(
            matches!(res, Err(ConfigError::Toml(_))),
            "'{bad}' must be rejected, got {res:?}"
        );
    }
}

#[test]
fn default_agent_deadline_and_default_workspace_values() {
    // default_agent: must be in allowed_agents; unset means the first one.
    let extra_claude = "[agents.claude]\ncommand = \"claude\"\ntransport = \"claude-stream-json\"";
    let cfg = Config::load_from_str(&cfg_with(
        extra_claude,
        "allowed_agents = [\"pi\", \"claude\"]\ndefault_agent = \"claude\"",
    ))
    .expect("an allowed default_agent");
    assert_eq!(cfg.profiles["test"].effective_default_agent(), Some("claude"));
    let cfg = Config::load_from_str(&cfg_with(extra_claude, "allowed_agents = [\"pi\", \"claude\"]"))
        .expect("no default_agent");
    assert_eq!(cfg.profiles["test"].effective_default_agent(), Some("pi"));
    let res = Config::load_from_str(&cfg_with(
        "",
        "allowed_agents = [\"pi\"]\ndefault_agent = \"agy\"",
    ));
    assert!(
        matches!(res, Err(ConfigError::InvalidProfile { .. })),
        "got {res:?}"
    );
    let res = Config::load_from_str(&cfg_with("", "allowed_agents = []"));
    assert!(
        matches!(res, Err(ConfigError::InvalidProfile { .. })),
        "got {res:?}"
    );

    // deadline_seconds >= 1.
    let res = Config::load_from_str(&cfg_with("", "deadline_seconds = 0"));
    assert!(
        matches!(res, Err(ConfigError::InvalidProfile { .. })),
        "got {res:?}"
    );
    let cfg = Config::load_from_str(&cfg_with("", "deadline_seconds = 1")).expect("1 is the minimum");
    assert_eq!(cfg.profiles["test"].deadline_seconds, 1);

    // default_workspace: empty | gateway.
    let cfg = Config::load_from_str(&cfg_with("", "default_workspace = \"gateway\"")).expect("gateway");
    assert_eq!(cfg.profiles["test"].default_workspace, DefaultWorkspace::Gateway);
    for bad in ["cwd", "Empty", ""] {
        let res = Config::load_from_str(&cfg_with("", &format!("default_workspace = \"{bad}\"")));
        assert!(
            matches!(res, Err(ConfigError::Toml(_))),
            "'{bad}' must be rejected, got {res:?}"
        );
    }
}

#[test]
fn workspace_dirs_are_canonicalised_and_must_exist() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("Work_Space");
    std::fs::create_dir(&ws).unwrap();
    std::fs::write(tmp.path().join("file.txt"), "x").unwrap();
    let canonical = std::fs::canonicalize(&ws).unwrap();

    // Forward slashes and a different case resolve to the one canonical folder.
    let written = toml_path(&ws).to_ascii_lowercase();
    let cfg =
        Config::load_from_str(&cfg_with("", &format!("workspace_dirs = [\"{written}\"]"))).expect("exists");
    let resolved = &cfg.profiles["test"].workspace_dirs;
    assert_eq!(resolved.len(), 1);
    let resolved_s = resolved[0].display().to_string();
    assert!(
        !resolved_s.starts_with(r"\\?\"),
        "the verbatim prefix is normalised away: {resolved_s}"
    );
    assert_eq!(
        resolved_s.to_ascii_lowercase(),
        canonical
            .display()
            .to_string()
            .trim_start_matches(r"\\?\")
            .to_ascii_lowercase()
    );

    let bad_entries = [
        toml_path(&tmp.path().join("missing")),      // doesn't exist
        toml_path(&tmp.path().join("file.txt")),     // not a directory
        "relative/dir".to_string(),                  // relative
        format!("{}/../Work_Space", toml_path(&ws)), // `..`
        "//server/share/dir".to_string(),            // UNC
    ];
    for entry in bad_entries {
        let res = Config::load_from_str(&cfg_with("", &format!("workspace_dirs = [\"{entry}\"]")));
        assert!(
            matches!(res, Err(ConfigError::WorkspaceDir { .. })),
            "'{entry}' must be rejected, got {res:?}"
        );
    }
}

#[test]
fn workspace_overlapping_the_gateways_folders_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let data_inside_ws = ws.join("data");
    let elsewhere = tmp.path().join("elsewhere");
    let appdata_gateway = tmp.path().join("appdata").join("gateway");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::create_dir_all(&appdata_gateway).unwrap();

    let load = |extra: &str| Config::load_from_str(&cfg_with("", extra)).expect("valid config");
    let ws_cfg = load(&format!("workspace_dirs = [\"{}\"]", toml_path(&ws)));

    // Disjoint folders: accepted.
    ws_cfg
        .check_workspace_overlap(&[elsewhere.clone(), appdata_gateway.clone()], None)
        .expect("disjoint folders are fine");

    // The data folder inside the workspace (it doesn't exist yet: resolved from its ancestor).
    let res = ws_cfg.check_workspace_overlap(std::slice::from_ref(&data_inside_ws), None);
    assert!(
        matches!(res, Err(ConfigError::WorkspaceOverlap { .. })),
        "got {res:?}"
    );

    // The workspace inside a protected folder (a %APPDATA%/gateway stand-in).
    let inner = appdata_gateway.join("inner");
    std::fs::create_dir_all(&inner).unwrap();
    let inner_cfg = load(&format!("workspace_dirs = [\"{}\"]", toml_path(&inner)));
    let res = inner_cfg.check_workspace_overlap(&[elsewhere.clone(), appdata_gateway.clone()], None);
    assert!(
        matches!(res, Err(ConfigError::WorkspaceOverlap { .. })),
        "got {res:?}"
    );

    // The same folder, written differently.
    let res =
        ws_cfg.check_workspace_overlap(&[std::path::PathBuf::from(toml_path(&ws).to_uppercase())], None);
    assert!(
        matches!(res, Err(ConfigError::WorkspaceOverlap { .. })),
        "got {res:?}"
    );

    // default_workspace = "gateway": the serve cwd is checked the same way.
    let gw_cfg = load("default_workspace = \"gateway\"");
    let res = gw_cfg.check_workspace_overlap(&[ws.join("gwdata")], Some(&ws));
    assert!(
        matches!(res, Err(ConfigError::WorkspaceOverlap { .. })),
        "got {res:?}"
    );
    gw_cfg
        .check_workspace_overlap(std::slice::from_ref(&elsewhere), Some(&ws))
        .expect("a cwd away from the gateway's folders is fine");
    // With default_workspace = "empty", the cwd is not a workspace and isn't checked.
    load("")
        .check_workspace_overlap(&[ws.join("gwdata")], Some(&ws))
        .expect("empty");
}

#[test]
fn check_warns_once_per_unrestricted_profile_and_exits_0() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("gateway.toml");
    std::fs::write(
        &path,
        format!(
            "[profiles.wide]\ntoken = \"{TOKEN_A}\"\ntool_policy = \"unrestricted\"\n\n\
             [profiles.narrow]\ntoken = \"{TOKEN_A}x\"\ntool_policy = \"read-only\"\n\n\
             [profiles.wide2]\ntoken = \"{TOKEN_A}y\"\ntool_policy = \"unrestricted\"\n"
        ),
    )
    .unwrap();

    let out = assert_cmd::Command::cargo_bin("gateway")
        .unwrap()
        .args(["check", "--config", path.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    let warnings: Vec<&str> = stdout.lines().filter(|l| l.starts_with("warning:")).collect();
    assert_eq!(
        warnings.len(),
        2,
        "one warning per unrestricted profile: {stdout}"
    );
    assert!(
        warnings
            .iter()
            .any(|l| l.contains("'wide'") && l.contains("unrestricted"))
    );
    assert!(warnings.iter().any(|l| l.contains("'wide2'")));
    assert!(!stdout.contains("'narrow'"));
    assert!(!stdout.contains(TOKEN_A), "check never prints a token");
}

#[test]
fn init_writes_the_p2_profile_keys() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("gateway.toml");
    gateway::config::init_config(&path).unwrap();

    let cfg = Config::load_from_path(&path).unwrap();
    assert_eq!(cfg.gateway.model_name, "orion");
    let z = &cfg.profiles["zephium"];
    let c = &cfg.profiles["cli"];
    assert_eq!(z.tool_policy, PolicyLevel::ReadOnly);
    assert_eq!(c.tool_policy, PolicyLevel::All);
    for p in [z, c] {
        assert_eq!(p.conversation_key, ConversationKeyMode::Hash);
        assert_eq!(p.default_workspace, DefaultWorkspace::Empty);
    }
    assert_eq!(
        z.aliases.get("claude-code-bridge").map(String::as_str),
        Some("orion")
    );

    // Written explicitly, so the file documents them.
    let text = std::fs::read_to_string(&path).unwrap();
    for line in [
        "tool_policy = \"read-only\"",
        "tool_policy = \"all\"",
        "conversation_key = \"hash\"",
        "default_workspace = \"empty\"",
        "model_name = \"orion\"",
        "# model = \"gemma4:31b-cloud\"",
    ] {
        assert!(text.contains(line), "init must write `{line}`:\n{text}");
    }
    assert!(
        !text.contains("auto_compact_limit"),
        "init must not write auto_compact_limit:\n{text}"
    );
    assert!(
        !text.contains("qwen2.5-coder"),
        "init must not write qwen2.5-coder:\n{text}"
    );
}

#[test]
fn s1_agents_pi_config_parses_with_all_defaults() {
    let toml_str = r#"
[server]
bind = "127.0.0.1"

[agents.pi]

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = Config::load_from_str(toml_str).expect("valid config with default [agents.pi]");
    let pi = cfg.agents.get("pi").expect("pi agent config present");
    assert_eq!(pi.command, "pi");
    assert_eq!(pi.transport, "pi-rpc");
    assert_eq!(pi.profile_dir, None);
    assert_eq!(pi.provider, None);
    assert_eq!(pi.model, None);
    assert_eq!(pi.key_command, None);
    assert!(pi.capabilities.vision);
    assert_eq!(pi.capabilities.context_tokens, 128_000);
    assert!(!pi.confines_paths);
    assert_eq!(pi.recycle_after_turns, 10);
}

#[test]
fn s1_agents_pi_config_with_custom_values() {
    let toml_str = r#"
[server]
bind = "127.0.0.1"

[agents.pi]
command = "custom-pi"
transport = "pi-rpc"
profile_dir = "C:/engines/pi"
provider = "ollama"
model = "gemma4:31b-cloud"
key_command = "C:/scripts/key.js"
capabilities = { vision = false, context_tokens = 64000 }
confines_paths = true
recycle_after_turns = 5

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = Config::load_from_str(toml_str).expect("valid config with custom [agents.pi]");
    let pi = cfg.agents.get("pi").expect("pi agent config present");
    assert_eq!(pi.command, "custom-pi");
    assert_eq!(pi.transport, "pi-rpc");
    assert_eq!(
        pi.profile_dir.as_deref(),
        Some(std::path::Path::new("C:/engines/pi"))
    );
    assert_eq!(pi.provider.as_deref(), Some("ollama"));
    assert_eq!(pi.model.as_deref(), Some("gemma4:31b-cloud"));
    assert_eq!(pi.key_command.as_deref(), Some("C:/scripts/key.js"));
    assert!(!pi.capabilities.vision);
    assert_eq!(pi.capabilities.context_tokens, 64_000);
    assert!(pi.confines_paths);
    assert_eq!(pi.recycle_after_turns, 5);
}

#[test]
fn s1_invalid_transport_fails_at_load_with_key_name() {
    let toml_str = r#"
[server]
bind = "127.0.0.1"

[agents.pi]
transport = "unsupported-mode"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let res = Config::load_from_str(toml_str);
    assert!(res.is_err(), "unknown transport must fail at load");
    let err_msg = format!("{}", res.unwrap_err());
    assert!(
        err_msg.contains("unsupported-mode") || err_msg.contains("transport"),
        "error must name unknown transport or key: {err_msg}"
    );
}

#[test]
fn s1_allowed_agent_with_no_usable_entry_fails_at_load() {
    let toml_str = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["fake", "nonexistent_agent"]
"#;
    let res = Config::load_from_str(toml_str);
    assert!(res.is_err(), "nonexistent agent in allowed_agents must fail");
    let err_msg = format!("{}", res.unwrap_err());
    assert!(
        err_msg.contains("nonexistent_agent"),
        "error must name the unusable agent: {err_msg}"
    );

    // Missing [agents.pi] with allowed_agents = ["fake", "pi"] is fine:
    let toml_pi_missing = r#"
[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["fake", "pi"]
"#;
    assert!(Config::load_from_str(toml_pi_missing).is_ok());
}

#[test]
fn s1_confines_paths_reaches_launch_plan() {
    let toml_true = r#"
[server]
bind = "127.0.0.1"

[agents.pi]
confines_paths = true

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = Config::load_from_str(toml_true).expect("valid config");
    let pi = cfg.agents.get("pi").expect("pi agent config");
    let plan = gateway::launch::launch_plan(
        gateway::launch::NativeAgent::Pi,
        PolicyLevel::ReadOnly,
        pi.confines_paths,
        &[],
    );
    assert_eq!(plan.own_tools, &["read", "grep", "find", "ls"]);

    let toml_false = r#"
[server]
bind = "127.0.0.1"

[agents.pi]
confines_paths = false

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = Config::load_from_str(toml_false).expect("valid config");
    let pi = cfg.agents.get("pi").expect("pi agent config");
    let plan = gateway::launch::launch_plan(
        gateway::launch::NativeAgent::Pi,
        PolicyLevel::ReadOnly,
        pi.confines_paths,
        &[],
    );
    assert!(plan.own_tools.is_empty());
}

#[test]
fn test_agent_config_and_profile_config_extensions_defaults() {
    let toml_str = r#"
[server]
bind = "127.0.0.1"

[agents.pi]

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    let cfg = Config::load_from_str(toml_str).expect("valid config with defaults");
    let pi = cfg.agents.get("pi").expect("pi agent config present");
    assert!(
        !pi.load_profile_extensions,
        "load_profile_extensions defaults to false"
    );
    assert!(pi.extensions.is_empty(), "extensions defaults to empty");

    let profile = cfg.profiles.get("test").expect("profile present");
    assert!(
        profile.pi_extensions.is_empty(),
        "pi_extensions defaults to empty"
    );

    // Also test direct deserialization from minimal TOML
    let agent_cfg: gateway::config::AgentConfig = toml::from_str("").expect("empty agent config");
    assert!(!agent_cfg.load_profile_extensions);
    assert!(agent_cfg.extensions.is_empty());

    let profile_cfg: gateway::config::ProfileConfig =
        toml::from_str("token = '0123456789abcdef0123456789abcdef'").expect("minimal profile config");
    assert!(profile_cfg.pi_extensions.is_empty());
}

#[test]
fn test_agent_config_and_profile_config_extensions_custom() {
    let toml_str = r#"
[server]
bind = "127.0.0.1"

[agents.pi]
load_profile_extensions = true
extensions = ["npm:pi-antigravity", "local:my-extension"]

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
pi_extensions = ["git:some-repo", "npm:another-ext"]
"#;
    let cfg = Config::load_from_str(toml_str).expect("valid config with custom extensions");
    let pi = cfg.agents.get("pi").expect("pi agent config present");
    assert!(pi.load_profile_extensions);
    assert_eq!(
        pi.extensions,
        vec!["npm:pi-antigravity".to_string(), "local:my-extension".to_string()]
    );

    let profile = cfg.profiles.get("test").expect("profile present");
    assert_eq!(
        profile.pi_extensions,
        vec!["git:some-repo".to_string(), "npm:another-ext".to_string()]
    );

    // Direct deserialization check
    let agent_toml = r#"
load_profile_extensions = true
extensions = ["npm:pi-antigravity"]
"#;
    let agent_cfg: gateway::config::AgentConfig = toml::from_str(agent_toml).expect("agent config");
    assert!(agent_cfg.load_profile_extensions);
    assert_eq!(agent_cfg.extensions, vec!["npm:pi-antigravity".to_string()]);

    let prof_toml = r#"
token = "0123456789abcdef0123456789abcdef"
pi_extensions = ["npm:foo"]
"#;
    let prof_cfg: gateway::config::ProfileConfig = toml::from_str(prof_toml).expect("profile config");
    assert_eq!(prof_cfg.pi_extensions, vec!["npm:foo".to_string()]);
}
