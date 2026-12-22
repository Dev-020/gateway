//! Integration tests for process spawning, environment allowlist, job objects, lock files, and startup sweep (Step S1).

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use gateway::process::{AgentLaunch, ProcessError, spawn_agent};
use gateway::supervisor::job::is_process_alive;

const FAKE_AGENT_BIN: &str = env!("CARGO_BIN_EXE_fake-agent");
const GATEWAY_BIN: &str = env!("CARGO_BIN_EXE_gateway");

#[tokio::test]
async fn test_environment_allowlist_and_canary() {
    // 1. Canary variable set in test's environment must never reach agent
    unsafe {
        std::env::set_var("CANARY_TEST_VAR_98765", "SECRET_CANARY_VALUE");
    }

    let temp = tempfile::tempdir().expect("temp dir");
    let launch = AgentLaunch {
        program: PathBuf::from(FAKE_AGENT_BIN),
        args: Vec::new(),
        cwd: temp.path().to_path_buf(),
        extra_env: Vec::new(),
    };

    let mut proc = spawn_agent(&launch).expect("spawn agent");

    // Check canary variable: must be UNSET
    proc.write_line(r##"{"type":"prompt","message":"#env CANARY_TEST_VAR_98765"}"##)
        .await
        .expect("write prompt");

    let mut received_unset = false;
    while let Some(msg) = proc.next_message().await {
        let val = msg.expect("valid message");
        if let Some(delta) = val
            .pointer("/assistantMessageEvent/delta")
            .and_then(|v| v.as_str())
            && delta == "UNSET"
        {
            received_unset = true;
        }
        if val.get("type").and_then(|v| v.as_str()) == Some("agent_settled") {
            break;
        }
    }
    assert!(received_unset, "canary variable must be UNSET in agent process");

    // 2. Allowlisted variable (e.g. PATH or SystemRoot) must reach agent
    proc.write_line(r##"{"type":"prompt","message":"#env PATH"}"##)
        .await
        .expect("write prompt");

    let mut received_set = false;
    while let Some(msg) = proc.next_message().await {
        let val = msg.expect("valid message");
        if let Some(delta) = val
            .pointer("/assistantMessageEvent/delta")
            .and_then(|v| v.as_str())
            && delta == "SET"
        {
            received_set = true;
        }
        if val.get("type").and_then(|v| v.as_str()) == Some("agent_settled") {
            break;
        }
    }
    assert!(
        received_set,
        "allowlisted variable PATH must be SET in agent process"
    );

    let _ = proc.stop().await;
}

#[tokio::test]
async fn test_launch_resolution_and_arguments() {
    let temp = tempfile::tempdir().expect("temp dir");

    // 1. Path resolution: bare name through a fake pi.cmd folder on PATH
    // Create fake pi.cmd and node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js
    let fake_npm_dir = temp.path().join("fake_npm");
    let cli_dir = fake_npm_dir.join("node_modules/@earendil-works/pi-coding-agent/dist/bundle");
    fs::create_dir_all(&cli_dir).expect("create cli dir");
    fs::write(fake_npm_dir.join("pi.cmd"), "@echo off\n").expect("write pi.cmd");
    let cli_js = cli_dir.join("cli.js");
    fs::write(&cli_js, "console.log('mock cli');\n").expect("write cli.js");

    let original_path = std::env::var("PATH").unwrap_or_default();
    let new_path = format!("{};{}", fake_npm_dir.display(), original_path);
    unsafe {
        std::env::set_var("PATH", &new_path);
    }

    let resolved = gateway::process::resolve_launch_command("pi").expect("resolve bare pi");
    assert_eq!(resolved.0, PathBuf::from("node"));
    assert_eq!(std::path::Path::new(&resolved.1[0]), cli_js.as_path());

    // Restore PATH
    unsafe {
        std::env::set_var("PATH", original_path);
    }

    // 2. Path resolution: path ending in .js
    let dummy_js = temp.path().join("script.js");
    fs::write(&dummy_js, "// test").expect("write js");
    let resolved_js =
        gateway::process::resolve_launch_command(&dummy_js.to_string_lossy()).expect("resolve js");
    assert_eq!(resolved_js.0, PathBuf::from("node"));
    assert_eq!(resolved_js.1, vec![dummy_js.to_string_lossy().to_string()]);

    // 3. Path resolution: exe path
    let resolved_exe = gateway::process::resolve_launch_command(FAKE_AGENT_BIN).expect("resolve exe");
    assert_eq!(resolved_exe.0, PathBuf::from(FAKE_AGENT_BIN));
    assert!(resolved_exe.1.is_empty());

    // 4. Arguments with spaces and quotes reach agent intact without cmd.exe mangling
    let special_arg = r#"arg with spaces and "nested quotes" and \backslashes\"#;
    let launch = AgentLaunch {
        program: PathBuf::from(FAKE_AGENT_BIN),
        args: vec![
            "--pid-dir".to_string(),
            temp.path().to_string_lossy().to_string(),
            special_arg.to_string(),
        ],
        cwd: temp.path().to_path_buf(),
        extra_env: Vec::new(),
    };
    let mut proc = spawn_agent(&launch).expect("spawn agent with special args");
    proc.write_line(r#"{"type":"prompt","message":"hello"}"#)
        .await
        .expect("write prompt");

    while let Some(msg) = proc.next_message().await {
        let val = msg.expect("msg");
        if val.get("type").and_then(|v| v.as_str()) == Some("agent_settled") {
            break;
        }
    }
    let _ = proc.stop().await;

    let args_path = temp.path().join("args.json");
    let args_json = fs::read_to_string(&args_path).expect("read args.json");
    let recorded_args: Vec<String> = serde_json::from_str(&args_json).expect("parse args.json");
    assert!(
        recorded_args.contains(&special_arg.to_string()),
        "special_arg must reach agent intact in args.json: {recorded_args:?}"
    );
}

#[test]
fn test_bare_key_command_resolves_to_itself_not_to_pi() {
    let temp = tempfile::tempdir().expect("temp dir");
    let bin_dir = temp.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("create bin dir");
    fs::write(bin_dir.join("pi.cmd"), "@echo off\r\n").expect("write pi.cmd");
    let bundle_dir = bin_dir
        .join("node_modules")
        .join("@earendil-works")
        .join("pi-coding-agent")
        .join("dist")
        .join("bundle");
    fs::create_dir_all(&bundle_dir).expect("create bundle dir");
    fs::write(bundle_dir.join("cli.js"), "// cli").expect("write cli.js");

    let key_cmd_path = bin_dir.join("get-key.cmd");
    fs::write(&key_cmd_path, "@echo off\r\necho secret\r\n").expect("write get-key.cmd");

    let original_path = std::env::var("PATH").unwrap_or_default();
    let new_path = format!("{};{}", bin_dir.display(), original_path);
    unsafe {
        std::env::set_var("PATH", &new_path);
    }

    let resolved_key = gateway::process::resolve_command("get-key").expect("resolve get-key");
    unsafe {
        std::env::set_var("PATH", original_path);
    }

    assert_eq!(resolved_key.0, PathBuf::from("cmd.exe"));
    assert_eq!(
        resolved_key.1,
        vec![
            "/d".to_string(),
            "/c".to_string(),
            key_cmd_path.to_string_lossy().to_string(),
        ]
    );
}

#[tokio::test]
async fn test_process_stop_behaviours() {
    let temp = tempfile::tempdir().expect("temp dir");

    // 1. EOF ends the fake agent cleanly
    {
        let launch = AgentLaunch {
            program: PathBuf::from(FAKE_AGENT_BIN),
            args: Vec::new(),
            cwd: temp.path().to_path_buf(),
            extra_env: Vec::new(),
        };
        let mut proc = spawn_agent(&launch).expect("spawn agent");
        let pid = proc.id().expect("has pid");
        assert!(is_process_alive(pid), "process should be alive initially");

        proc.close_stdin();
        let status = tokio::time::timeout(Duration::from_secs(2), proc.wait())
            .await
            .expect("exits within 2s on EOF")
            .expect("wait status");
        assert!(status.success(), "exited cleanly on EOF");
        assert!(!is_process_alive(pid), "process should be dead after EOF");
    }

    // 2. One that ignores EOF is killed within 2s plus a little slack
    {
        let launch = AgentLaunch {
            program: PathBuf::from(FAKE_AGENT_BIN),
            args: vec!["--ignore-eof".to_string()],
            cwd: temp.path().to_path_buf(),
            extra_env: Vec::new(),
        };
        let mut proc = spawn_agent(&launch).expect("spawn agent");
        let pid = proc.id().expect("has pid");
        assert!(is_process_alive(pid), "process should be alive initially");

        // stop() closes stdin, waits up to 2s, then kills
        let start = std::time::Instant::now();
        let status = proc.stop().await.expect("stop succeeds");
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(1800),
            "waited for timeout before kill, elapsed: {:?}",
            elapsed
        );
        assert!(
            elapsed <= Duration::from_millis(3500),
            "killed promptly after timeout, elapsed: {:?}",
            elapsed
        );
        assert!(!is_process_alive(pid), "process must be dead after stop()");
        let _ = status;
    }

    // 3. Dropping an AgentProcess kills its process
    {
        let launch = AgentLaunch {
            program: PathBuf::from(FAKE_AGENT_BIN),
            args: Vec::new(),
            cwd: temp.path().to_path_buf(),
            extra_env: Vec::new(),
        };
        let proc = spawn_agent(&launch).expect("spawn agent");
        let pid = proc.id().expect("has pid");
        assert!(is_process_alive(pid));

        drop(proc);
        // Give OS a moment to reap killed process
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !is_process_alive(pid),
            "dropping AgentProcess must kill the process"
        );
    }
}

#[tokio::test]
async fn test_job_object_kills_child_and_grandchild() {
    let temp = tempfile::tempdir().expect("temp dir");
    let job_dir = temp.path().join("job_test");
    fs::create_dir_all(&job_dir).expect("create job dir");

    // 1. With Job: host assigns to job, spawns child which spawns grandchild
    let mut host = tokio::process::Command::new(FAKE_AGENT_BIN)
        .kill_on_drop(true)
        .args(["--job-host", &job_dir.to_string_lossy()])
        .spawn()
        .expect("spawn job host");

    // Wait until child.pid and grandchild.pid are written
    let grandchild_pid_file = job_dir.join("grandchild.pid");
    let child_pid_file = job_dir.join("child.pid");
    for _ in 0..50 {
        if grandchild_pid_file.exists() && child_pid_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(grandchild_pid_file.exists(), "grandchild pid must be written");

    let child_pid: u32 = fs::read_to_string(&child_pid_file)
        .expect("read child pid")
        .trim()
        .parse()
        .expect("parse child pid");
    let grandchild_pid: u32 = fs::read_to_string(&grandchild_pid_file)
        .expect("read grandchild pid")
        .trim()
        .parse()
        .expect("parse grandchild pid");

    assert!(is_process_alive(child_pid), "child must be alive");
    assert!(is_process_alive(grandchild_pid), "grandchild must be alive");

    // Kill host hard
    host.kill().await.expect("kill host hard");

    // Wait up to 5s for child and grandchild to be terminated by Windows job object
    let mut both_dead = false;
    for _ in 0..50 {
        if !is_process_alive(child_pid) && !is_process_alive(grandchild_pid) {
            both_dead = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        both_dead,
        "both child (pid {child_pid}) and grandchild (pid {grandchild_pid}) must be terminated by job object within 5s"
    );

    // 2. Control case: without job (--no-job), grandchild stays alive
    let control_dir = temp.path().join("control_test");
    fs::create_dir_all(&control_dir).expect("create control dir");

    let mut host_control = tokio::process::Command::new(FAKE_AGENT_BIN)
        .kill_on_drop(true)
        .args(["--job-host", &control_dir.to_string_lossy(), "--no-job"])
        .spawn()
        .expect("spawn control host");

    let control_child_file = control_dir.join("child.pid");
    let control_grandchild_file = control_dir.join("grandchild.pid");
    for _ in 0..50 {
        if control_child_file.exists() && control_grandchild_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let control_child_pid: u32 = fs::read_to_string(&control_child_file)
        .expect("read control child pid")
        .trim()
        .parse()
        .expect("parse child pid");
    let control_grandchild_pid: u32 = fs::read_to_string(&control_grandchild_file)
        .expect("read control grandchild pid")
        .trim()
        .parse()
        .expect("parse pid");

    assert!(is_process_alive(control_child_pid));
    assert!(is_process_alive(control_grandchild_pid));

    // Kill host control
    host_control.kill().await.expect("kill control host");
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Without job object, child and grandchild should still be alive!
    let alive_without_job = is_process_alive(control_grandchild_pid);
    // Cleanup control processes manually
    #[cfg(windows)]
    unsafe {
        for pid in [control_child_pid, control_grandchild_pid] {
            let h = windows_sys::Win32::System::Threading::OpenProcess(
                windows_sys::Win32::System::Threading::PROCESS_TERMINATE,
                0,
                pid,
            );
            if !h.is_null() {
                windows_sys::Win32::System::Threading::TerminateProcess(h, 1);
                windows_sys::Win32::Foundation::CloseHandle(h);
            }
        }
    }
    assert!(
        alive_without_job,
        "grandchild without job object must still be alive after parent killed"
    );
}

#[tokio::test]
async fn test_lock_file_and_startup_sweep() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("gateway_data");
    fs::create_dir_all(&data_dir).expect("create data dir");

    // Write a valid config file in temp dir
    let cfg_path = temp.path().join("gateway.toml");
    let toml = r#"
[server]
bind = "127.0.0.1"
port = 18456

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    fs::write(&cfg_path, toml).expect("write config");

    // Pre-create leftover work folders under data_dir/work/
    let work_leftover1 = data_dir.join("work").join("old_conv_1");
    let work_leftover2 = data_dir.join("work").join("old_conv_2");
    fs::create_dir_all(&work_leftover1).expect("create leftover 1");
    fs::create_dir_all(&work_leftover2).expect("create leftover 2");
    fs::write(work_leftover1.join("file.txt"), "leftover data").expect("write leftover");

    // Unrelated folder in data_dir should NOT be swept
    let keep_dir = data_dir.join("other_data");
    fs::create_dir_all(&keep_dir).expect("create other dir");
    fs::write(keep_dir.join("keep.txt"), "keep").expect("write keep");

    // 1. Start gateway serve on data_dir
    let mut server1 = tokio::process::Command::new(GATEWAY_BIN)
        .kill_on_drop(true)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--port",
            "18456",
        ])
        .spawn()
        .expect("spawn server 1");

    // Wait for lock file to appear
    let lock_file = data_dir.join("gateway.lock");
    for _ in 0..50 {
        if lock_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(lock_file.exists(), "gateway.lock must be created by serve");
    let lock_content_1 = fs::read_to_string(&lock_file).expect("read lock 1");
    println!(
        "server1.id(): {:?}, lock file: {}",
        server1.id(),
        lock_content_1.trim()
    );
    println!(
        "is_process_alive(server1.id()): {}",
        is_process_alive(server1.id().unwrap())
    );

    // 2. Verify startup sweep removed leftover work/ folders and kept other folders
    assert!(!work_leftover1.exists(), "leftover work folder 1 must be swept");
    assert!(!work_leftover2.exists(), "leftover work folder 2 must be swept");
    assert!(keep_dir.exists(), "unrelated directory must NOT be swept");

    // 3. Second serve on the same data folder is refused
    let server2_output = tokio::process::Command::new(GATEWAY_BIN)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--port",
            "18457",
        ])
        .output()
        .await
        .expect("run server 2");

    let stderr2 = String::from_utf8_lossy(&server2_output.stderr);
    let stdout2 = String::from_utf8_lossy(&server2_output.stdout);
    println!("SERVER 2 STATUS: {:?}", server2_output.status);
    println!("SERVER 2 STDOUT: {stdout2}");
    println!("SERVER 2 STDERR: {stderr2}");
    assert!(
        !server2_output.status.success(),
        "second serve on same data folder must fail"
    );
    assert!(
        stderr2.contains("lock")
            || stderr2.contains("PID")
            || stderr2.contains(&data_dir.to_string_lossy().to_string()),
        "stderr must explain lock refusal: {stderr2}"
    );

    // 4. Second serve with its OWN --data-dir runs
    let data_dir2 = temp.path().join("gateway_data_2");
    fs::create_dir_all(&data_dir2).expect("create data dir 2");
    let mut server3 = tokio::process::Command::new(GATEWAY_BIN)
        .kill_on_drop(true)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir2.to_string_lossy(),
            "--port",
            "18458",
        ])
        .spawn()
        .expect("spawn server 3 with own data dir");

    let lock_file2 = data_dir2.join("gateway.lock");
    for _ in 0..50 {
        if lock_file2.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        lock_file2.exists(),
        "server with own data dir must acquire its own lock"
    );

    // Clean up server 3
    let _ = server3.kill().await;

    // Clean up server 1
    let _ = server1.kill().await;

    // 5. Stale lock (a dead PID) is taken over
    // Write dead PID to lock file
    let dead_pid = 9999999u32;
    fs::write(&lock_file, format!("{dead_pid}\n")).expect("write stale lock");

    let mut server_takeover = tokio::process::Command::new(GATEWAY_BIN)
        .kill_on_drop(true)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--port",
            "18459",
        ])
        .spawn()
        .expect("spawn server taking over stale lock");

    // Wait and check lock file has new PID
    tokio::time::sleep(Duration::from_millis(500)).await;
    let lock_content = fs::read_to_string(&lock_file).expect("read lock");
    let active_pid: u32 = lock_content.trim().parse().expect("parse active pid");
    assert_ne!(
        active_pid, dead_pid,
        "stale lock must be replaced with new active PID"
    );
    assert_eq!(
        active_pid,
        server_takeover.id().expect("has id"),
        "active pid must match new server"
    );

    let _ = server_takeover.kill().await;
}

#[tokio::test]
async fn test_invalid_json_error_redacts_line_content() {
    let temp = tempfile::tempdir().expect("temp dir");
    let canary = "CANARY_SECRET_DATA_XYZ_98765";

    // Launch fake agent with --emit-raw to output invalid JSON containing canary
    let launch = AgentLaunch {
        program: PathBuf::from(FAKE_AGENT_BIN),
        args: vec![
            "--emit-raw".to_string(),
            format!("{{invalid json with secret {canary}}}"),
        ],
        cwd: temp.path().to_path_buf(),
        extra_env: Vec::new(),
    };
    let mut proc = spawn_agent(&launch).expect("spawn agent");

    let msg = proc.next_message().await.expect("has message");
    let err = msg.expect_err("must be error for invalid json");

    let display_str = format!("{err}");
    let debug_str = format!("{err:?}");

    assert!(
        !display_str.contains(canary),
        "Display output must not contain canary: {display_str}"
    );
    assert!(
        !debug_str.contains(canary),
        "Debug output must not contain canary: {debug_str}"
    );
    match err {
        ProcessError::InvalidJson { length, .. } => {
            assert!(length > 0);
        }
        other => panic!("expected ProcessError::InvalidJson, got {other:?}"),
    }

    let _ = proc.stop().await;
}

#[tokio::test]
async fn test_unbounded_line_read_stops_at_limit_and_recovers() {
    let temp = tempfile::tempdir().expect("temp dir");

    // Launch fake agent with --burst-unbounded (9 MiB without newline, then valid json)
    let launch = AgentLaunch {
        program: PathBuf::from(FAKE_AGENT_BIN),
        args: vec!["--burst-unbounded".to_string()],
        cwd: temp.path().to_path_buf(),
        extra_env: Vec::new(),
    };
    let mut proc = spawn_agent(&launch).expect("spawn agent");

    // First message must be LineTooLong, arriving before the writer finishes
    let first = proc.next_message().await.expect("first message");
    match first {
        Err(ProcessError::LineTooLong(len)) => {
            assert!(len >= gateway::process::MAX_STDOUT_LINE_BYTES);
        }
        other => panic!("expected LineTooLong, got {other:?}"),
    }

    // Next message after the newline must be the valid JSON object
    let second = proc.next_message().await.expect("second message");
    let val = second.expect("valid JSON after recovering from LineTooLong");
    assert_eq!(val.get("type").and_then(|v| v.as_str()), Some("agent_settled"));

    let _ = proc.stop().await;
}

#[tokio::test]
async fn test_gateway_serve_clean_shutdown_removes_lock_file() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("gateway_data");
    fs::create_dir_all(&data_dir).expect("create data dir");

    let cfg_path = temp.path().join("gateway.toml");
    let toml = r#"
[server]
bind = "127.0.0.1"
port = 18465

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
"#;
    fs::write(&cfg_path, toml).expect("write config");

    let mut cmd = tokio::process::Command::new(GATEWAY_BIN);
    cmd.kill_on_drop(true);
    cmd.args([
        "serve",
        "--config",
        &cfg_path.to_string_lossy(),
        "--data-dir",
        &data_dir.to_string_lossy(),
        "--port",
        "18465",
    ]);
    #[cfg(windows)]
    {
        cmd.creation_flags(0x00000200); // CREATE_NEW_PROCESS_GROUP
    }
    let mut server = cmd.spawn().expect("spawn server");
    let pid = server.id().expect("server pid");

    let lock_file = data_dir.join("gateway.lock");
    for _ in 0..50 {
        if lock_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(lock_file.exists(), "gateway.lock must be created");

    // Send Ctrl-Break to the server's process group
    #[cfg(windows)]
    {
        gateway::supervisor::job::send_ctrl_break(pid).expect("send ctrl break");
    }

    let status = tokio::time::timeout(Duration::from_secs(5), server.wait())
        .await
        .expect("server exits within 5s on ctrl break")
        .expect("wait status");

    assert_eq!(status.code(), Some(0), "clean shutdown must exit with 0");
    assert!(
        !lock_file.exists(),
        "gateway.lock must be removed on clean shutdown"
    );
}

#[test]
fn test_sweep_work_dir_does_not_follow_junctions() {
    let temp = tempfile::tempdir().expect("temp dir");
    let outside_dir2 = temp.path().join("outside2");
    let victim_subdir = outside_dir2.join("precious_folder");
    let victim_file = victim_subdir.join("important.txt");
    fs::create_dir_all(&victim_subdir).expect("create victim subdir");
    fs::write(&victim_file, "do not delete").expect("write victim file");

    let data_dir2 = temp.path().join("data2");
    fs::create_dir_all(&data_dir2).expect("create data2");
    let work_dir2 = data_dir2.join("work");
    let status = std::process::Command::new("cmd")
        .args([
            "/c",
            "mklink",
            "/J",
            &work_dir2.to_string_lossy(),
            &outside_dir2.to_string_lossy(),
        ])
        .status()
        .expect("mklink");
    assert!(status.success(), "mklink junction must succeed");

    gateway::sweep_work_dir(&data_dir2).expect("sweep");
    let file_existed = victim_file.exists();
    let _ = std::process::Command::new("cmd")
        .args(["/c", "rmdir", &work_dir2.to_string_lossy()])
        .status();
    assert!(
        file_existed,
        "sweep_work_dir must not follow work/ junction and delete files outside work/"
    );
}

/// Start the fake (Pi's rpc mode) with a child it started, and return the child's pid.
async fn spawn_with_child(dir: &std::path::Path) -> (gateway::process::AgentProcess, u32) {
    let launch = AgentLaunch {
        program: PathBuf::from(FAKE_AGENT_BIN),
        args: vec!["--ignore-eof".to_string()],
        cwd: dir.to_path_buf(),
        extra_env: Vec::new(),
    };
    let mut proc = spawn_agent(&launch).expect("spawn agent");
    let dir_arg = dir.to_string_lossy().replace('\\', "/");
    proc.write_line(&format!(r##"{{"type":"prompt","message":"#child {dir_arg}"}}"##))
        .await
        .expect("write prompt");
    // The reply names the child; wait for it so the child exists.
    let mut named = false;
    while let Some(msg) = proc.next_message().await {
        let val = msg.expect("valid message");
        if val
            .pointer("/assistantMessageEvent/delta")
            .and_then(|v| v.as_str())
            .is_some_and(|d| d.starts_with("child:"))
        {
            named = true;
            break;
        }
    }
    assert!(named, "the fake named its child");
    let child: u32 = fs::read_to_string(dir.join("child.pid"))
        .expect("child.pid")
        .trim()
        .parse()
        .expect("pid");
    assert!(is_process_alive(child));
    (proc, child)
}

async fn assert_gone_within(pid: u32, secs: u64, what: &str) {
    let started = std::time::Instant::now();
    while is_process_alive(pid) && started.elapsed() < Duration::from_secs(secs) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!is_process_alive(pid), "{what}: the child outlived its agent");
}

#[tokio::test]
async fn test_stopping_or_killing_an_agent_ends_the_processes_it_started() {
    // stop() on an agent that ignores EOF ends in a kill: the child goes too.
    let temp = tempfile::tempdir().expect("temp dir");
    let (proc, child) = spawn_with_child(temp.path()).await;
    proc.stop_shared().await.expect("stop");
    assert_gone_within(child, 4, "stop").await;

    // kill() likewise.
    let temp = tempfile::tempdir().expect("temp dir");
    let (proc, child) = spawn_with_child(temp.path()).await;
    proc.kill().await.expect("kill");
    assert_gone_within(child, 4, "kill").await;

    // And so does dropping the process (the job's handle closes).
    let temp = tempfile::tempdir().expect("temp dir");
    let (proc, child) = spawn_with_child(temp.path()).await;
    drop(proc);
    assert_gone_within(child, 4, "drop").await;
}
