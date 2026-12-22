use assert_cmd::Command;
use gateway::config::Config;
use std::fs;

#[test]
fn init_writes_once_and_refuses_second_time_and_prints_no_token() {
    let temp_dir = tempfile::tempdir().expect("temp dir creation");
    let config_path = temp_dir.path().join("gateway.toml");

    // 1. First init should succeed
    let mut cmd = Command::cargo_bin("gateway").expect("gateway binary");
    let assert = cmd
        .args(["init", "--config", config_path.to_str().unwrap()])
        .assert()
        .success();

    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");

    // Verify file was created
    assert!(config_path.exists(), "gateway.toml should be created");

    // Read generated config to extract tokens
    let cfg = Config::load_from_path(&config_path).expect("read config");
    assert!(cfg.profiles.contains_key("zephium"));
    assert!(cfg.profiles.contains_key("cli"));

    for (name, prof) in &cfg.profiles {
        let token = prof.token.expose_secret();
        assert!(
            token.len() >= 32,
            "generated token for {name} must be at least 32 bytes"
        );
        assert!(
            !stdout.contains(token),
            "init output must never print token for {name}"
        );
    }

    assert_eq!(stdout.trim(), config_path.to_str().unwrap());

    // 2. Second init must refuse to overwrite and fail
    let mut cmd_second = Command::cargo_bin("gateway").expect("gateway binary");
    cmd_second
        .args(["init", "--config", config_path.to_str().unwrap()])
        .assert()
        .failure();
}

#[test]
fn token_show_prints_token() {
    let temp_dir = tempfile::tempdir().expect("temp dir creation");
    let config_path = temp_dir.path().join("gateway.toml");

    // Create config via init
    let mut init_cmd = Command::cargo_bin("gateway").expect("gateway binary");
    init_cmd
        .args(["init", "--config", config_path.to_str().unwrap()])
        .assert()
        .success();

    // Read the actual tokens via Config
    let cfg = Config::load_from_path(&config_path).expect("load config");
    let zephium_token = cfg
        .profiles
        .get("zephium")
        .expect("zephium profile")
        .token
        .expose_secret();
    let cli_token = cfg
        .profiles
        .get("cli")
        .expect("cli profile")
        .token
        .expose_secret();

    // Run `token zephium --show`
    let mut token_cmd = Command::cargo_bin("gateway").expect("gateway binary");
    let assert = token_cmd
        .args([
            "token",
            "zephium",
            "--show",
            "--config",
            config_path.to_str().unwrap(),
        ])
        .assert()
        .success();

    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8 stdout");
    assert_eq!(stdout.trim(), zephium_token);

    // Run `token cli --show`
    let mut token_cmd_cli = Command::cargo_bin("gateway").expect("gateway binary");
    let assert_cli = token_cmd_cli
        .args([
            "token",
            "cli",
            "--show",
            "--config",
            config_path.to_str().unwrap(),
        ])
        .assert()
        .success();

    let stdout_cli = String::from_utf8(assert_cli.get_output().stdout.clone()).expect("utf8 stdout");
    assert_eq!(stdout_cli.trim(), cli_token);
}

#[test]
fn check_passes_on_valid_file_and_fails_on_bad_one() {
    let temp_dir = tempfile::tempdir().expect("temp dir creation");
    let valid_config_path = temp_dir.path().join("gateway.toml");

    // Initialize valid config
    let mut init_cmd = Command::cargo_bin("gateway").expect("gateway binary");
    init_cmd
        .args(["init", "--config", valid_config_path.to_str().unwrap()])
        .assert()
        .success();

    // 1. check passes on valid file
    let mut check_valid = Command::cargo_bin("gateway").expect("gateway binary");
    check_valid
        .args(["check", "--config", valid_config_path.to_str().unwrap()])
        .assert()
        .success();

    // 2. check fails on bad config: non-loopback host
    let bad_host_path = temp_dir.path().join("bad_host.toml");
    fs::write(
        &bad_host_path,
        r#"
[server]
bind = "0.0.0.0"

[profiles.zephium]
token = "0123456789abcdef0123456789abcdef"
"#,
    )
    .expect("write bad host config");

    let mut check_bad_host = Command::cargo_bin("gateway").expect("gateway binary");
    check_bad_host
        .args(["check", "--config", bad_host_path.to_str().unwrap()])
        .assert()
        .failure();

    // 3. check fails on bad config: token too short
    let bad_token_path = temp_dir.path().join("bad_token.toml");
    fs::write(
        &bad_token_path,
        r#"
[server]
bind = "127.0.0.1"

[profiles.zephium]
token = "short"
"#,
    )
    .expect("write bad token config");

    let mut check_bad_token = Command::cargo_bin("gateway").expect("gateway binary");
    check_bad_token
        .args(["check", "--config", bad_token_path.to_str().unwrap()])
        .assert()
        .failure();
}

#[test]
fn check_prints_cooling_agents_and_ignores_expired() {
    let temp_dir = tempfile::tempdir().expect("temp dir creation");
    let config_path = temp_dir.path().join("gateway.toml");
    let data_dir = temp_dir.path().join("data");
    fs::create_dir_all(&data_dir).expect("data dir");

    Command::cargo_bin("gateway")
        .expect("gateway binary")
        .args(["init", "--config", config_path.to_str().unwrap()])
        .assert()
        .success();

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let ends_future = now_secs + 4350; // ~1h 12m
    let ends_past = now_secs.saturating_sub(10);
    fs::write(
        data_dir.join(gateway::router::COOLDOWNS_FILENAME),
        format!(
            r#"{{"pi":{{"code":"quota","count":2,"ends_at":{ends_future}}},"agy":{{"code":"network","count":1,"ends_at":{ends_past}}}}}"#
        ),
    )
    .expect("write cooldowns");

    let output = Command::cargo_bin("gateway")
        .expect("gateway binary")
        .args([
            "check",
            "--config",
            config_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .output()
        .expect("run check");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("agent 'pi': cooling down (quota), ends in 1h 12m"),
        "stdout: {stdout}"
    );
    assert!(
        !stdout.contains("agent 'agy': cooling down"),
        "expired entry must not print: {stdout}"
    );
}

#[test]
fn check_skips_cooldowns_when_disabled_and_caps_duration() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    std::fs::write(
        data_dir.join(gateway::router::COOLDOWNS_FILENAME),
        format!(
            r#"{{"pi":{{"code":"quota","count":1,"ends_at":{}}}}}"#,
            now_secs + 3600
        ),
    )
    .unwrap();

    // Disabled: prints no cooldown lines.
    std::fs::write(
        &config_path,
        r#"
[gateway]
agent_cooldown = false

[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#,
    )
    .unwrap();
    let out = Command::cargo_bin("gateway")
        .unwrap()
        .args([
            "check",
            "--config",
            config_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!stdout.contains("cooling down"), "stdout: {stdout}");

    // Enabled with 120s cap: clamps displayed remaining to 2m.
    std::fs::write(
        &config_path,
        r#"
[gateway]
agent_cooldown = true
agent_cooldown_max_seconds = 120

[server]
bind = "127.0.0.1"

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#,
    )
    .unwrap();
    let out = Command::cargo_bin("gateway")
        .unwrap()
        .args([
            "check",
            "--config",
            config_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("agent 'pi': cooling down (quota), ends in 2m"),
        "stdout: {stdout}"
    );
}
