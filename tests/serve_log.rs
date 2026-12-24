use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use gateway::config::Config;
use gateway::serve_log::{ServeLog, ServeLogConfig};
use tracing_subscriber::layer::SubscriberExt;

// 2026-12-12T12:00:00Z = 20799 * 86400 + 43200
const BASE_SECS: u64 = 20_799 * 86_400 + 43_200;

fn fake_clock(secs: Arc<AtomicU64>) -> gateway::serve_log::Clock {
    Arc::new(move || UNIX_EPOCH + Duration::from_secs(secs.load(Ordering::Relaxed)))
}

#[derive(Clone, Default)]
struct CaptureWriter {
    buf: Arc<Mutex<Vec<u8>>>,
}

impl CaptureWriter {
    fn text(&self) -> String {
        let guard = self.buf.lock().unwrap();
        String::from_utf8_lossy(&guard).into_owned()
    }
}

struct CaptureGuard(Arc<Mutex<Vec<u8>>>);

impl Write for CaptureGuard {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureWriter {
    type Writer = CaptureGuard;

    fn make_writer(&'a self) -> Self::Writer {
        CaptureGuard(Arc::clone(&self.buf))
    }
}

static GLOBAL_CAPTURE: OnceLock<CaptureWriter> = OnceLock::new();

fn ensure_global_capture() -> &'static CaptureWriter {
    GLOBAL_CAPTURE.get_or_init(|| {
        let cap = CaptureWriter::default();
        let sub = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(cap.clone()),
        );
        let _ = tracing::subscriber::set_global_default(sub);
        cap
    })
}

#[test]
fn writes_plain_text_to_utc_day_file_without_ansi() {
    let dir = tempfile::tempdir().expect("tempdir");
    let clock_secs = Arc::new(AtomicU64::new(BASE_SECS));
    let mut cfg = ServeLogConfig::new(dir.path().to_path_buf());
    cfg.clock = fake_clock(clock_secs);

    let sink = ServeLog::start_with(cfg);
    let sub = tracing_subscriber::registry().with(
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(sink.writer()),
    );
    tracing::subscriber::with_default(sub, || {
        tracing::info!("hello serve log");
        tracing::warn!("something happened");
    });
    sink.shutdown();

    let log_path = dir.path().join("gateway-2026-12-12.log");
    let content = fs::read_to_string(&log_path).expect("read day log");
    assert!(content.contains("hello serve log"), "got: {content}");
    assert!(content.contains("something happened"), "got: {content}");
    assert!(
        !content.contains('\x1b'),
        "log file must not contain ANSI escapes: {content}"
    );
}

#[test]
fn rolls_over_at_size_limit_and_day_change() {
    let dir = tempfile::tempdir().expect("tempdir");
    let clock_secs = Arc::new(AtomicU64::new(BASE_SECS));
    let mut cfg = ServeLogConfig::new(dir.path().to_path_buf());
    cfg.file_limit_bytes = 40;
    cfg.clock = fake_clock(Arc::clone(&clock_secs));

    let sink = ServeLog::start_with(cfg);
    sink.write_line(b"line-1-aaaaaaaaaaaaaaaaaaaa\n"); // 28 bytes
    sink.write_line(b"line-2-bbbbbbbbbbbbbbbbbbbb\n"); // +28 > 40 -> .1.log
    sink.write_line(b"line-3-cccccccccccccccccccc\n"); // +28 > 40 -> .2.log

    // Wait briefly so the writer processes the first day's lines before we advance the clock.
    std::thread::sleep(Duration::from_millis(50));
    clock_secs.fetch_add(86_400, Ordering::Relaxed);
    sink.write_line(b"day-2-line\n");
    sink.shutdown();

    let f0 = fs::read_to_string(dir.path().join("gateway-2026-12-12.log")).expect("f0");
    let f1 = fs::read_to_string(dir.path().join("gateway-2026-12-12.1.log")).expect("f1");
    let f2 = fs::read_to_string(dir.path().join("gateway-2026-12-12.2.log")).expect("f2");
    let f_next = fs::read_to_string(dir.path().join("gateway-2026-12-13.log")).expect("next day");

    assert_eq!(f0, "line-1-aaaaaaaaaaaaaaaaaaaa\n");
    assert_eq!(f1, "line-2-bbbbbbbbbbbbbbbbbbbb\n");
    assert_eq!(f2, "line-3-cccccccccccccccccccc\n");
    assert_eq!(f_next, "day-2-line\n");
}

#[test]
fn retention_deletes_old_and_excess_files_but_keeps_others() {
    let dir = tempfile::tempdir().expect("tempdir");
    let logs = dir.path();

    // More than 14 days before 2026-12-12 -> deleted by age limit.
    let too_old = logs.join("gateway-2026-11-27.log");
    fs::write(&too_old, b"1234567890").unwrap();

    // Exactly 14 days before 2026-12-12 -> kept by age, but oldest for size cap.
    let boundary = logs.join("gateway-2026-11-28.log");
    fs::write(&boundary, vec![b'a'; 30]).unwrap();

    // Newer files: 30 bytes each.
    let d10_0 = logs.join("gateway-2026-12-10.log");
    let d10_1 = logs.join("gateway-2026-12-10.1.log");
    let d11_0 = logs.join("gateway-2026-12-11.log");
    fs::write(&d10_0, vec![b'b'; 30]).unwrap();
    fs::write(&d10_1, vec![b'c'; 30]).unwrap();
    fs::write(&d11_0, vec![b'd'; 30]).unwrap();

    // Files that must NEVER be touched.
    let outcome = logs.join("outcomes-2026-11-01.jsonl");
    let unrelated = logs.join("notes.txt");
    let near_bak = logs.join("gateway-2026-11-01.log.bak");
    let near_bad_date = logs.join("gateway-2026-02-30.log");
    let near_zero_idx = logs.join("gateway-2026-11-01.0.log");
    for p in [&outcome, &unrelated, &near_bak, &near_bad_date, &near_zero_idx] {
        fs::write(p, b"keep-me").unwrap();
    }

    let clock_secs = Arc::new(AtomicU64::new(BASE_SECS));
    let mut cfg = ServeLogConfig::new(logs.to_path_buf());
    cfg.age_limit_days = 14;
    cfg.total_limit_bytes = 60; // 2 * 30 bytes fit; boundary (11-28) and 12-10.log must go.
    cfg.clock = fake_clock(clock_secs);

    let sink = ServeLog::start_with(cfg);
    sink.shutdown();

    assert!(!too_old.exists(), "15-day-old file must be deleted");
    assert!(!boundary.exists(), "oldest file must be deleted for total cap");
    assert!(
        !d10_0.exists(),
        "second oldest file must be deleted for total cap"
    );
    assert!(d10_1.exists(), "12-10.1.log (30B) fits in 60B cap");
    assert!(d11_0.exists(), "12-11.log (30B) fits in 60B cap");

    for p in [&outcome, &unrelated, &near_bak, &near_bad_date, &near_zero_idx] {
        assert!(p.exists(), "must never touch {}", p.display());
    }
}

#[test]
fn full_queue_drops_without_blocking() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = ServeLogConfig::new(dir.path().to_path_buf());
    cfg.channel_capacity = 2;

    let sink = ServeLog::start_with(cfg);
    for i in 0..50_000 {
        sink.write_line(format!("burst-{i}\n").as_bytes());
    }
    let dropped = sink.dropped();
    sink.shutdown();

    assert!(dropped > 0, "expected dropped > 0 on tiny bounded queue");
}

#[test]
fn unwritable_folder_warns_once_and_discards() {
    let cap = ensure_global_capture();
    let dir = tempfile::tempdir().expect("tempdir");
    let blocker = dir.path().join("blocker");
    fs::write(&blocker, b"not a dir").expect("write blocker file");

    let mut cfg = ServeLogConfig::new(blocker.join("logs"));
    cfg.clock = Arc::new(|| SystemTime::UNIX_EPOCH + Duration::from_secs(BASE_SECS));

    let sink = ServeLog::start_with(cfg);
    for i in 0..10 {
        sink.write_line(format!("discard-{i}\n").as_bytes());
    }
    let stats = sink.shutdown();

    assert!(
        stats.io_errors >= 1,
        "expected io_errors >= 1, got {}",
        stats.io_errors
    );
    let captured = cap.text();
    let warn_count = captured
        .lines()
        .filter(|l| l.contains("serve log: cannot"))
        .count();
    assert_eq!(
        warn_count, 1,
        "expected exactly one warning in the window, got:\n{captured}"
    );
}

#[test]
fn sentinel_event_matches_window_and_adds_nothing_else() {
    let dir = tempfile::tempdir().expect("tempdir");
    let clock_secs = Arc::new(AtomicU64::new(BASE_SECS));
    let mut cfg = ServeLogConfig::new(dir.path().to_path_buf());
    cfg.clock = fake_clock(clock_secs);

    let sink = ServeLog::start_with(cfg);
    let window = CaptureWriter::default();

    let sub = tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(window.clone()),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(sink.writer()),
        );

    let sentinel = "SENTINEL_SECRET_XYZ_987";
    tracing::subscriber::with_default(sub, || {
        tracing::info!("ordinary event without secrets");
        tracing::warn!(secret = sentinel, "event carrying sentinel");
    });
    sink.shutdown();

    let file_text = fs::read_to_string(dir.path().join("gateway-2026-12-12.log")).expect("read file");
    let window_text = window.text();

    let file_lines: Vec<&str> = file_text
        .lines()
        .map(|l| &l[l.find(' ').expect("timestamp separator")..])
        .collect();
    let window_lines: Vec<&str> = window_text
        .lines()
        .map(|l| &l[l.find(' ').expect("timestamp separator")..])
        .collect();

    assert_eq!(
        file_lines, window_lines,
        "file text must equal window plain text for the same events"
    );
    assert_eq!(file_text.matches(sentinel).count(), 1);
}

#[test]
fn config_log_file_defaults_to_true_and_parses_false() {
    assert!(Config::default().gateway.log_file);
    let cfg: Config = toml::from_str("[gateway]\nlog_file = false\n").expect("parses");
    assert!(!cfg.gateway.log_file);
    let cfg: Config = toml::from_str("[gateway]\nmodel_name = \"orion\"\n").expect("parses");
    assert!(cfg.gateway.log_file);
}

fn write_test_config(path: &std::path::Path, log_file: bool) {
    let toml_str = format!(
        r#"[gateway]
model_name = "orion"
log_file = {log_file}

[server]
bind = "127.0.0.1"
port = 0

[profiles.cli]
token = "test-token-0123456789abcdef0123456789"
tool_policy = "none"
allowed_agents = ["fake"]
default_agent = "fake"
"#
    );
    fs::write(path, toml_str).expect("write config");
}

#[test]
fn serve_cli_log_file_false_creates_no_logs_folder() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");
    write_test_config(&cfg_path, false);

    let mut child = Command::new(env!("CARGO_BIN_EXE_gateway"))
        .args([
            "serve",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn gateway serve");

    let stdout = child.stdout.take().expect("stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read stdout");
        if n == 0 || line.starts_with("Listening on http://") {
            break;
        }
    }
    let _ = child.kill();
    let _ = child.wait();

    assert!(
        !data_dir.join("logs").exists(),
        "logs/ must not be created when log_file = false"
    );
}

#[test]
fn serve_cli_starts_with_localhost_and_bracketed_ipv6() {
    for (bind, expected_prefix) in [
        ("localhost", "Listening on http://127.0.0.1:"),
        ("[::1]", "Listening on http://[::1]:"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg_path = dir.path().join("gateway.toml");
        let data_dir = dir.path().join("data");
        let toml_str = format!(
            r#"
[server]
bind = "{bind}"
port = 0

[gateway]
log_file = false

[profiles.test]
token = "0123456789abcdef0123456789abcdef"
allowed_agents = ["fake"]
default_agent = "fake"
"#
        );
        fs::write(&cfg_path, toml_str).expect("write config");

        let mut child = Command::new(env!("CARGO_BIN_EXE_gateway"))
            .args([
                "serve",
                "--config",
                cfg_path.to_str().unwrap(),
                "--data-dir",
                data_dir.to_str().unwrap(),
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn gateway serve");

        let stdout = child.stdout.take().expect("stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).expect("read stdout");
            if n == 0 || line.starts_with("Listening on http://") {
                break;
            }
        }
        let _ = child.kill();
        let _ = child.wait();

        assert!(
            line.starts_with(expected_prefix),
            "bind = {bind:?}: expected stdout line starting with {expected_prefix:?}, got {line:?}"
        );
    }
}

#[test]
fn serve_cli_logs_startup_version_and_bind_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");
    write_test_config(&cfg_path, true);

    // Occupy a port so `gateway serve` fails at TcpListener::bind after installing the sink.
    let occupied = TcpListener::bind("127.0.0.1:0").expect("bind occupied port");
    let port = occupied.local_addr().unwrap().port();

    let output = Command::new(env!("CARGO_BIN_EXE_gateway"))
        .args([
            "serve",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--port",
            &port.to_string(),
        ])
        .output()
        .expect("run gateway serve");

    assert!(!output.status.success(), "expected bind failure");

    let logs_dir = data_dir.join("logs");
    let entries: Vec<_> = fs::read_dir(&logs_dir)
        .expect("logs dir created")
        .filter_map(Result::ok)
        .map(|e| e.path())
        .collect();
    assert_eq!(entries.len(), 1, "expected one log file: {entries:?}");

    let content = fs::read_to_string(&entries[0]).expect("read serve log");
    let expected_ver = format!("gateway {} serving", env!("CARGO_PKG_VERSION"));
    assert!(
        content.contains(&expected_ver),
        "missing version line '{expected_ver}' in:\n{content}"
    );
    assert!(
        content.contains("cannot bind to"),
        "missing bind error in:\n{content}"
    );
    assert!(!content.contains('\x1b'), "no ANSI escapes in:\n{content}");
}
