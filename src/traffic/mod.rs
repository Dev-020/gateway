//! Client-side traffic capture, redaction, storage, and retention.
//!
//! - Files live at `<data-dir>/traffic/YYYY-MM-DD.jsonl` (UTC).
//! - Folder access is restricted to the current OS user before the first write; if that fails,
//!   capture stays off with one content-free warning.
//! - Records travel over a bounded channel to one writer task (`try_send`): a full channel or
//!   disk error drops the record, counts it, and warns once without content.
//! - Retention runs at start, hourly, on UTC day rollover, and when total size exceeds `max_mb`:
//!   files older than `keep_days` are deleted, then oldest files first (and the current day's
//!   file may be trimmed from its oldest records) until total size is within `max_mb`.

pub mod assemble;
pub mod capture;
pub mod http;
pub mod redact;

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::config::DashboardConfig;
use crate::outcome::format_rfc3339_ms;
use crate::subscriptions::oauth::{FolderAccess, SystemFolderAccess};

/// Default bounded channel capacity for traffic records.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 1024;
/// Default maximum total queued bytes waiting for the traffic writer (16 MB).
pub const DEFAULT_QUEUE_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Maximum serialized byte length of a single JSONL traffic record line (2 MB).
pub const MAX_RECORD_BYTES: usize = 2 * 1024 * 1024;
/// Default periodic retention interval (1 hour).
pub const DEFAULT_RETENTION_INTERVAL: Duration = Duration::from_secs(3600);
/// Maximum serialized byte length of a single JSONL attempt record line (512 KB).
pub const MAX_ATTEMPT_RECORD_BYTES: usize = 512 * 1024;

pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Token usage captured from a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
}

/// One tool call summary captured from a reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficToolCall {
    pub name: String,
    /// First 16 hex chars of SHA-256 of the redacted arguments string.
    pub args_hash: String,
}

/// One captured client-side request/reply record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrafficRecord {
    pub id: String,
    /// RFC 3339 UTC milliseconds (`YYYY-MM-DDTHH:MM:SS.sssZ`).
    pub ts: String,
    pub profile: String,
    pub conversation: Option<String>,
    pub model: Option<String>,
    pub answered_by: Option<String>,
    /// `"ok"`, `"error"`, or `"cancelled"`.
    pub status: String,
    pub http_status: Option<u16>,
    pub duration_ms: u64,
    pub stream: bool,
    pub usage: Option<TrafficUsage>,
    pub finish_reason: Option<String>,
    pub tool_calls: Vec<TrafficToolCall>,
    pub request: Option<Value>,
    pub reply: Option<Value>,
    pub error: Option<Value>,
    pub truncated: bool,
}

/// Target of one upstream attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptTarget {
    /// `"agent"`, `"passthrough"`, or `"subscription"`.
    pub tier: String,
    /// Agent kind, upstream name, or subscription name.
    pub name: String,
    pub model: Option<String>,
}

/// One captured upstream attempt record (written to the same daily JSONL files as [`TrafficRecord`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AttemptRecord {
    /// Always `"attempt"`.
    pub kind: String,
    pub id: String,
    /// Client-side [`TrafficRecord::id`] for this turn, if capture was active.
    pub parent: Option<String>,
    /// RFC 3339 UTC milliseconds (`YYYY-MM-DDTHH:MM:SS.sssZ`).
    pub ts: String,
    /// 1-based ordinal of this attempt within the turn.
    pub n: u32,
    pub target: AttemptTarget,
    /// `"ok"`, `"failed"`, `"cancelled"`, or `"skipped"`.
    pub status: String,
    pub failure: Option<String>,
    /// Redacted failure or status message, capped to 256 bytes.
    pub message: Option<String>,
    /// Target name that took over when this attempt escalated (`null` otherwise).
    pub took_over_by: Option<String>,
    pub first_byte_ms: Option<u64>,
    pub duration_ms: u64,
    pub sent: Option<Value>,
    pub received: Option<Value>,
    pub usage: Option<TrafficUsage>,
    pub finish_reason: Option<String>,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refusal_line: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_asked: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_in_id: Option<String>,
}

/// One parsed line from a daily traffic JSONL file.
#[derive(Debug, Clone, PartialEq)]
pub enum TrafficLine {
    Request(TrafficRecord),
    Attempt(AttemptRecord),
}

/// Configuration and test seams for [`TrafficLog`].
#[derive(Clone)]
pub struct TrafficLogConfig {
    pub traffic_dir: PathBuf,
    pub capture: bool,
    pub capture_upstream: bool,
    pub keep_days: u64,
    pub max_bytes: u64,
    pub channel_capacity: usize,
    pub retention_interval: Duration,
    pub clock: Clock,
    pub folder_access: Arc<dyn FolderAccess>,
}

impl TrafficLogConfig {
    pub fn from_dashboard(traffic_dir: PathBuf, cfg: &DashboardConfig) -> Self {
        Self {
            traffic_dir,
            capture: cfg.capture,
            capture_upstream: cfg.capture_upstream,
            keep_days: cfg.keep_days,
            max_bytes: cfg.max_mb.saturating_mul(1024 * 1024),
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            retention_interval: DEFAULT_RETENTION_INTERVAL,
            clock: Arc::new(SystemTime::now),
            folder_access: Arc::new(SystemFolderAccess),
        }
    }
}

#[derive(Default)]
struct Stats {
    dropped: AtomicU64,
    io_errors: AtomicU64,
    queued_bytes: AtomicU64,
    warned_drop: AtomicBool,
    warned_io: AtomicBool,
}

struct QueuedRecord {
    date: String,
    line: Vec<u8>,
    stats: Arc<Stats>,
}

impl Drop for QueuedRecord {
    fn drop(&mut self) {
        self.stats
            .queued_bytes
            .fetch_sub(self.line.len() as u64, Ordering::AcqRel);
    }
}

#[derive(Clone)]
enum QueueSink {
    Writer(mpsc::Sender<QueuedRecord>),
    Test(mpsc::Sender<TrafficRecord>),
    TestAttempt(mpsc::Sender<AttemptRecord>),
}

/// Handle to the traffic capture log. Cheap to clone; disabled handles drop silently.
#[derive(Clone)]
pub struct TrafficLog {
    sink: Option<QueueSink>,
    capture_upstream: bool,
    stats: Arc<Stats>,
    clock: Clock,
    queue_max_bytes: u64,
}

impl Default for TrafficLog {
    fn default() -> Self {
        Self::disabled()
    }
}

impl TrafficLog {
    /// A handle that captures nothing and creates no directory.
    pub fn disabled() -> Self {
        Self {
            sink: None,
            capture_upstream: false,
            stats: Arc::new(Stats::default()),
            clock: Arc::new(SystemTime::now),
            queue_max_bytes: DEFAULT_QUEUE_MAX_BYTES,
        }
    }

    /// Start traffic capture using `[dashboard]` settings.
    pub fn start(traffic_dir: &Path, cfg: &DashboardConfig) -> Self {
        Self::start_with(TrafficLogConfig::from_dashboard(traffic_dir.to_path_buf(), cfg))
    }

    /// Start traffic capture with explicit config/seams (for tests).
    pub fn start_with(cfg: TrafficLogConfig) -> Self {
        let mut log = Self::disabled();
        log.clock = cfg.clock.clone();
        if !cfg.capture {
            return log;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!("traffic capture disabled: no async runtime");
            return log;
        };
        if let Err(e) = ensure_restricted_dir(&cfg.traffic_dir, cfg.folder_access.as_ref()) {
            tracing::warn!(
                "traffic capture disabled: cannot prepare '{}': {e}",
                cfg.traffic_dir.display()
            );
            return log;
        }

        let (tx, rx) = mpsc::channel(cfg.channel_capacity.max(1));
        log.sink = Some(QueueSink::Writer(tx));
        log.capture_upstream = cfg.capture_upstream;
        runtime.spawn(writer_task(rx, cfg, log.stats.clone()));
        log
    }

    /// A handle whose records go to `tx` and nowhere else (for full-channel tests).
    pub fn with_sender(tx: mpsc::Sender<TrafficRecord>) -> Self {
        let mut log = Self::disabled();
        log.sink = Some(QueueSink::Test(tx));
        log
    }

    /// A handle whose attempt records go to `tx` and nowhere else (for full-channel tests).
    pub fn with_attempt_sender(tx: mpsc::Sender<AttemptRecord>) -> Self {
        let mut log = Self::disabled();
        log.sink = Some(QueueSink::TestAttempt(tx));
        log.capture_upstream = true;
        log
    }

    pub fn is_enabled(&self) -> bool {
        self.sink.is_some()
    }

    /// Whether upstream attempt capture is active (`capture = true` and `capture_upstream = true`).
    pub fn is_upstream_enabled(&self) -> bool {
        self.sink.is_some() && self.capture_upstream
    }

    pub fn now_rfc3339(&self) -> String {
        format_rfc3339_ms((self.clock)())
    }

    pub(crate) fn note_drop(&self, reason: &'static str) {
        self.stats.dropped.fetch_add(1, Ordering::Relaxed);
        if !self.stats.warned_drop.swap(true, Ordering::Relaxed) {
            tracing::warn!("traffic capture: a record was dropped ({reason})");
        }
    }

    fn enqueue_line(&self, tx: &mpsc::Sender<QueuedRecord>, date: String, mut line: Vec<u8>) {
        line.push(b'\n');
        let size = line.len() as u64;
        let reserved = self
            .stats
            .queued_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                let next = cur.checked_add(size)?;
                (next <= self.queue_max_bytes).then_some(next)
            })
            .is_ok();
        if !reserved {
            self.note_drop("queue byte limit reached");
            return;
        }
        let queued = QueuedRecord {
            date,
            line,
            stats: Arc::clone(&self.stats),
        };
        if tx.try_send(queued).is_err() {
            self.note_drop("queue full or writer gone");
        }
    }

    /// Queue a redacted record without waiting or failing.
    pub fn record(&self, mut rec: TrafficRecord) {
        let Some(sink) = &self.sink else { return };
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assemble::cap_record_size(&mut rec, MAX_RECORD_BYTES);
            match sink {
                QueueSink::Test(tx) => {
                    if tx.try_send(rec).is_err() {
                        self.note_drop("queue full or writer gone");
                    }
                }
                QueueSink::TestAttempt(_) => {}
                QueueSink::Writer(tx) => {
                    let date: String = rec.ts.chars().take(10).collect();
                    match serde_json::to_vec(&rec) {
                        Ok(line) => self.enqueue_line(tx, date, line),
                        Err(_) => {
                            self.stats.io_errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }));
        if res.is_err() {
            self.note_drop("capture panic");
        }
    }

    /// Queue a redacted upstream attempt record without waiting or failing.
    pub fn record_attempt(&self, mut rec: AttemptRecord) {
        if !self.is_upstream_enabled() {
            return;
        }
        let Some(sink) = &self.sink else { return };
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assemble::cap_attempt_record_size(&mut rec, MAX_ATTEMPT_RECORD_BYTES);
            match sink {
                QueueSink::TestAttempt(tx) => {
                    if tx.try_send(rec).is_err() {
                        self.note_drop("queue full or writer gone");
                    }
                }
                QueueSink::Test(_) => {}
                QueueSink::Writer(tx) => {
                    let date: String = rec.ts.chars().take(10).collect();
                    match serde_json::to_vec(&rec) {
                        Ok(line) => self.enqueue_line(tx, date, line),
                        Err(_) => {
                            self.stats.io_errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }));
        if res.is_err() {
            self.note_drop("capture panic");
        }
    }

    /// Number of records dropped because the bounded queue was full/over byte cap or panicked.
    pub fn dropped(&self) -> u64 {
        self.stats.dropped.load(Ordering::Relaxed)
    }

    /// Number of write/I/O errors observed by the writer task.
    pub fn io_errors(&self) -> u64 {
        self.stats.io_errors.load(Ordering::Relaxed)
    }

    /// Total serialized bytes currently queued for or being written by the writer task.
    pub fn queued_bytes(&self) -> u64 {
        self.stats.queued_bytes.load(Ordering::Relaxed)
    }
}

fn ensure_restricted_dir(dir: &Path, access: &dyn FolderAccess) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    access.restrict_dir(dir)
}

/// Generate a random 24-hex request id (`tr_<24 hex>`).
pub fn new_request_id() -> String {
    let a: u64 = rand::random();
    let b: u32 = rand::random();
    format!("tr_{a:016x}{b:08x}")
}

/// Generate a random 24-hex attempt id (`at_<24 hex>`).
pub fn new_attempt_id() -> String {
    let a: u64 = rand::random();
    let b: u32 = rand::random();
    format!("at_{a:016x}{b:08x}")
}

struct DayFile {
    date: String,
    file: File,
}

struct Writer {
    cfg: TrafficLogConfig,
    current: Option<DayFile>,
    known_total_bytes: u64,
}

impl Writer {
    fn new(cfg: TrafficLogConfig) -> Self {
        Self {
            cfg,
            current: None,
            known_total_bytes: 0,
        }
    }

    fn run_retention(&mut self) {
        self.current = None;
        let today = utc_days((self.cfg.clock)());
        self.known_total_bytes = enforce_retention(
            &self.cfg.traffic_dir,
            today,
            self.cfg.keep_days,
            self.cfg.max_bytes,
        );
    }

    fn write(&mut self, date: &str, line: &[u8]) -> io::Result<()> {
        let path = self.cfg.traffic_dir.join(format!("{date}.jsonl"));
        if self.current.is_some() && !path.exists() {
            self.current = None;
        }
        if self.current.as_ref().is_none_or(|c| c.date != date) {
            let switched_day = self.current.is_some();
            if switched_day {
                self.run_retention();
            }
            ensure_restricted_dir(&self.cfg.traffic_dir, self.cfg.folder_access.as_ref())
                .map_err(io::Error::other)?;
            let file = open_day_file(&path)?;
            self.current = Some(DayFile {
                date: date.to_string(),
                file,
            });
        }
        let Some(cur) = self.current.as_mut() else {
            return Err(io::Error::other("no open traffic file"));
        };
        let res = cur.file.write_all(line).and_then(|()| cur.file.flush());
        if res.is_err() {
            self.current = None;
            return res;
        }
        self.known_total_bytes = self.known_total_bytes.saturating_add(line.len() as u64);
        if self.known_total_bytes > self.cfg.max_bytes {
            self.run_retention();
        }
        Ok(())
    }
}

fn open_day_file(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // Allow `gateway traffic clear` and retention to delete/replace while open.
        opts.share_mode(0b111);
    }
    let mut file = opts.open(path)?;
    let bytes = std::fs::read(path)?;
    let keep = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    if keep < bytes.len() {
        file.set_len(keep as u64)?;
    }
    file.seek(SeekFrom::Start(keep as u64))?;
    Ok(file)
}

async fn writer_task(mut rx: mpsc::Receiver<QueuedRecord>, cfg: TrafficLogConfig, stats: Arc<Stats>) {
    let interval = cfg.retention_interval.max(Duration::from_secs(1));
    let mut writer = Some(Writer::new(cfg));

    // Startup retention off the async executor.
    if let Some(mut w) = writer.take()
        && let Ok(w_back) = tokio::task::spawn_blocking(move || {
            w.run_retention();
            w
        })
        .await
    {
        writer = Some(w_back);
    }

    let start = tokio::time::Instant::now() + interval;
    let mut ticker = tokio::time::interval_at(start, interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            maybe_rec = rx.recv() => {
                let Some(queued) = maybe_rec else { break };
                let Some(mut w) = writer.take() else { break };
                let joined = tokio::task::spawn_blocking(move || {
                    let res = w.write(&queued.date, &queued.line);
                    drop(queued);
                    (w, res)
                })
                .await;
                match joined {
                    Ok((w, res)) => {
                        writer = Some(w);
                        if res.is_err() {
                            stats.io_errors.fetch_add(1, Ordering::Relaxed);
                            if !stats.warned_io.swap(true, Ordering::Relaxed) {
                                tracing::warn!("traffic capture: a record could not be written");
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            _ = ticker.tick() => {
                let Some(mut w) = writer.take() else { break };
                if let Ok(w_back) = tokio::task::spawn_blocking(move || {
                    w.run_retention();
                    w
                })
                .await
                {
                    writer = Some(w_back);
                }
            }
        }
    }
}

/// Enforce retention on `traffic_dir` (`keep_days`, then `max_bytes`).
/// Only files matching `YYYY-MM-DD.jsonl` are ever deleted or trimmed.
/// Returns the total byte size of remaining traffic files.
pub fn enforce_retention(traffic_dir: &Path, today_days: i64, keep_days: u64, max_bytes: u64) -> u64 {
    let Ok(entries) = std::fs::read_dir(traffic_dir) else {
        return 0;
    };

    let age_limit = i64::try_from(keep_days).unwrap_or(i64::MAX);
    let mut kept: Vec<(i64, PathBuf, u64)> = Vec::new();
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else { continue };
        if !ft.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else { continue };
        let Some(days) = parse_traffic_filename(name_str) else {
            continue;
        };

        let path = entry.path();
        if today_days - days > age_limit {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
        kept.push((days, path, size));
    }

    let mut total: u64 = kept.iter().map(|(_, _, s)| *s).sum();
    if total <= max_bytes {
        return total;
    }

    // Trim down to ~90% of max_bytes so subsequent records append without rewriting on every write.
    let target_bytes = (max_bytes / 10)
        .saturating_mul(9)
        .saturating_add((max_bytes % 10).saturating_mul(9) / 10)
        .max(u64::from(max_bytes > 0));

    // Oldest day first.
    kept.sort_by_key(|(days, _, _)| *days);

    // Delete older day files first, leaving at most the newest day file for record trimming.
    let len = kept.len();
    for (idx, (_, path, size)) in kept.iter().enumerate() {
        if total <= target_bytes {
            break;
        }
        if idx + 1 == len {
            // Newest/current day file: trim from its oldest records instead of deleting wholesale.
            let budget = target_bytes.saturating_sub(total.saturating_sub(*size));
            if let Ok(new_size) = trim_oldest_records(path, budget) {
                total = total.saturating_sub(*size).saturating_add(new_size);
            }
            break;
        }
        if std::fs::remove_file(path).is_ok() {
            total = total.saturating_sub(*size);
        }
    }

    total
}

/// Trim `path` from its oldest lines so its byte size is `<= max_bytes`.
fn trim_oldest_records(path: &Path, max_bytes: u64) -> io::Result<u64> {
    let bytes = std::fs::read(path)?;
    let max_usize = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    if bytes.len() <= max_usize {
        return Ok(bytes.len() as u64);
    }

    let min_cut = bytes.len() - max_usize;
    let cut = if min_cut == 0 {
        0
    } else {
        // Find the earliest newline at or after `min_cut - 1` so we start at a complete record.
        match bytes[min_cut - 1..].iter().position(|&b| b == b'\n') {
            Some(rel) => min_cut - 1 + rel + 1,
            None => bytes.len(),
        }
    };

    let kept = &bytes[cut..];
    if kept.is_empty() {
        std::fs::remove_file(path)?;
        return Ok(0);
    }

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(
        ".traffic_trim_{}_{}.tmp",
        std::process::id(),
        rand::random::<u64>()
    ));
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(kept)?;
        f.flush()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = crate::subscriptions::oauth::rename_with_retry(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(kept.len() as u64)
}

/// Statistics returned by [`clear_traffic_dir`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClearStats {
    pub deleted_files: usize,
    pub freed_bytes: u64,
}

/// Delete all `YYYY-MM-DD.jsonl` files in `traffic_dir`. Never deletes other files.
pub fn clear_traffic_dir(traffic_dir: &Path) -> io::Result<ClearStats> {
    let entries = match std::fs::read_dir(traffic_dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ClearStats::default()),
        Err(e) => return Err(e),
    };
    let mut stats = ClearStats::default();
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else { continue };
        if !ft.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else { continue };
        if parse_traffic_filename(name_str).is_none() {
            continue;
        }
        let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
        match std::fs::remove_file(entry.path()) {
            Ok(()) => {
                stats.deleted_files += 1;
                stats.freed_bytes = stats.freed_bytes.saturating_add(size);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(stats)
}

/// Read all known records (`TrafficRecord` and `AttemptRecord`) from one `YYYY-MM-DD.jsonl` file.
/// Blank lines and unknown future `kind` lines are skipped; an incomplete last line (torn tail) is
/// ignored; earlier malformed lines error.
pub fn read_traffic_lines(path: &Path) -> io::Result<Vec<TrafficLine>> {
    #[derive(Deserialize)]
    struct KindPeek {
        #[serde(default)]
        kind: Option<String>,
    }

    let bytes = std::fs::read(path)?;
    let lines: Vec<(usize, &[u8])> = bytes
        .split(|b| *b == b'\n')
        .map(|l| l.strip_suffix(b"\r").unwrap_or(l))
        .enumerate()
        .filter(|(_, l)| !l.iter().all(u8::is_ascii_whitespace))
        .collect();
    let mut out = Vec::with_capacity(lines.len());
    for (i, (no, line)) in lines.iter().enumerate() {
        let is_last = i + 1 == lines.len();
        let peek = match serde_json::from_slice::<KindPeek>(line) {
            Ok(p) => p,
            Err(_) if is_last => continue,
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: line {}: {e}", path.display(), no + 1),
                ));
            }
        };
        match peek.kind.as_deref() {
            None | Some("request") => match serde_json::from_slice::<TrafficRecord>(line) {
                Ok(rec) => out.push(TrafficLine::Request(rec)),
                Err(_) if is_last => {}
                Err(e) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{}: line {}: {e}", path.display(), no + 1),
                    ));
                }
            },
            Some("attempt") => match serde_json::from_slice::<AttemptRecord>(line) {
                Ok(att) => out.push(TrafficLine::Attempt(att)),
                Err(_) if is_last => {}
                Err(e) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{}: line {}: {e}", path.display(), no + 1),
                    ));
                }
            },
            Some(_) => {}
        }
    }
    Ok(out)
}

/// Read client-side request records from one `YYYY-MM-DD.jsonl` file (attempt lines are skipped).
pub fn read_traffic_records(path: &Path) -> io::Result<Vec<TrafficRecord>> {
    Ok(read_traffic_lines(path)?
        .into_iter()
        .filter_map(|line| match line {
            TrafficLine::Request(rec) => Some(rec),
            TrafficLine::Attempt(_) => None,
        })
        .collect())
}

/// Read upstream attempt records from one `YYYY-MM-DD.jsonl` file.
pub fn read_attempt_records(path: &Path) -> io::Result<Vec<AttemptRecord>> {
    Ok(read_traffic_lines(path)?
        .into_iter()
        .filter_map(|line| match line {
            TrafficLine::Attempt(att) => Some(att),
            TrafficLine::Request(_) => None,
        })
        .collect())
}

/// Parse `YYYY-MM-DD.jsonl` into UTC days since 1970-01-01. Rejects any other filename.
pub fn parse_traffic_filename(name: &str) -> Option<i64> {
    let date_part = name.strip_suffix(".jsonl")?;
    let bytes = date_part.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    if !bytes[..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let y: i64 = date_part[..4].parse().ok()?;
    let m: u32 = date_part[5..7].parse().ok()?;
    let d: u32 = date_part[8..10].parse().ok()?;
    crate::serve_log::days_from_civil(y, m, d)
}

/// UTC days since 1970-01-01 for `t`.
pub fn utc_days(t: SystemTime) -> i64 {
    let secs = t.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs();
    (secs / 86_400) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_traffic_filename_is_strict() {
        let d = crate::serve_log::days_from_civil(2026, 12, 17).unwrap();
        assert_eq!(parse_traffic_filename("2026-12-17.jsonl"), Some(d));
        assert_eq!(parse_traffic_filename("2026-02-30.jsonl"), None);
        assert_eq!(parse_traffic_filename("2026-12-17.jsonl.bak"), None);
        assert_eq!(parse_traffic_filename("traffic-2026-12-17.jsonl"), None);
        assert_eq!(parse_traffic_filename("outcomes-2026-12-17.jsonl"), None);
        assert_eq!(parse_traffic_filename("notes.txt"), None);
    }

    #[test]
    fn failed_write_recovers_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("2026-12-17.jsonl");
        std::fs::write(&file, b"{\"id\":\"1\"}\n{\"par").unwrap();
        let mut w = Writer {
            cfg: TrafficLogConfig::from_dashboard(dir.path().to_path_buf(), &DashboardConfig::default()),
            current: Some(DayFile {
                date: "2026-12-17".to_string(),
                file: File::open(&file).unwrap(),
            }),
            known_total_bytes: 0,
        };
        assert!(w.write("2026-12-17", b"{\"id\":\"2\"}\n").is_err());
        assert!(w.current.is_none());
        w.write("2026-12-17", b"{\"id\":\"2\"}\n").unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"{\"id\":\"1\"}\n{\"id\":\"2\"}\n");
    }
}
