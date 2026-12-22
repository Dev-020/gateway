//! The `serve` log: writes `tracing` events to `<data-dir>/logs/gateway-YYYY-MM-DD.log`.
//!
//! - Written by `serve` only, when `[gateway] log_file` is `true` (the default).
//! - Receives formatted plain-text lines (no ANSI colour codes) over a bounded `sync_channel`
//!   (capacity 4096, `try_send`). A full queue drops the line and counts it; a request never waits.
//! - A dedicated `std::thread` writes each line directly to the file as it arrives.
//! - Rolls over at UTC day change and when the current file reaches 10 MB (`.1.log`, `.2.log`, ...).
//! - At start and at each new file, deletes `gateway-*.log` files older than 14 days, then the
//!   oldest (by date, then index) until total size is at most 50 MB. Never touches `outcomes-*.jsonl`
//!   or any other file.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, OnceLock, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Default per-file size limit before rolling to `.1.log`, `.2.log`, ... (10 MB).
pub const DEFAULT_FILE_LIMIT_BYTES: u64 = 10 * 1024 * 1024;
/// Default retention age in UTC days.
pub const DEFAULT_AGE_LIMIT_DAYS: i64 = 14;
/// Default total size cap across all `gateway-*.log` files (50 MB).
pub const DEFAULT_TOTAL_LIMIT_BYTES: u64 = 50 * 1024 * 1024;
/// Default bounded channel capacity.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 4096;

pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Configuration and test seams for [`ServeLog`].
#[derive(Clone)]
pub struct ServeLogConfig {
    pub logs_dir: PathBuf,
    pub file_limit_bytes: u64,
    pub age_limit_days: i64,
    pub total_limit_bytes: u64,
    pub channel_capacity: usize,
    pub clock: Clock,
}

impl ServeLogConfig {
    pub fn new(logs_dir: PathBuf) -> Self {
        Self {
            logs_dir,
            file_limit_bytes: DEFAULT_FILE_LIMIT_BYTES,
            age_limit_days: DEFAULT_AGE_LIMIT_DAYS,
            total_limit_bytes: DEFAULT_TOTAL_LIMIT_BYTES,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            clock: Arc::new(SystemTime::now),
        }
    }
}

/// Final counters returned by [`ServeLog::shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServeLogStats {
    pub dropped: u64,
    pub io_errors: u64,
}

#[derive(Default)]
struct Stats {
    dropped: AtomicU64,
    io_errors: AtomicU64,
    warned_drop: AtomicBool,
    warned_io: AtomicBool,
}

struct ServeLogSlot {
    tx: RwLock<Option<SyncSender<Vec<u8>>>>,
    stats: Arc<Stats>,
}

impl ServeLogSlot {
    fn empty() -> Self {
        Self {
            tx: RwLock::new(None),
            stats: Arc::new(Stats::default()),
        }
    }
}

static GLOBAL_SLOT: OnceLock<Arc<ServeLogSlot>> = OnceLock::new();

fn global_slot() -> &'static Arc<ServeLogSlot> {
    GLOBAL_SLOT.get_or_init(|| Arc::new(ServeLogSlot::empty()))
}

/// Returns a [`tracing_subscriber::fmt::MakeWriter`] backed by the process-global `serve` log slot.
///
/// Before [`install_global`] is called (or when `log_file = false`), this discards all writes.
pub fn global_writer() -> ServeLogMakeWriter {
    ServeLogMakeWriter {
        slot: Arc::clone(global_slot()),
    }
}

/// Starts the `serve` file log in `logs_dir` and installs it into the process-global slot.
///
/// Dropping the returned [`ServeLog`] clears the global slot and flushes the writer queue.
pub fn install_global(logs_dir: PathBuf) -> ServeLog {
    ServeLog::start_into(ServeLogConfig::new(logs_dir), Some(Arc::clone(global_slot())))
}

/// A running `serve` log sink. Dropping it flushes all queued lines and joins the writer thread.
pub struct ServeLog {
    slot: Arc<ServeLogSlot>,
    clear_on_drop: bool,
    thread: Option<JoinHandle<()>>,
}

impl ServeLog {
    /// Start a standalone `serve` log sink with default limits.
    pub fn start(logs_dir: PathBuf) -> Self {
        Self::start_with(ServeLogConfig::new(logs_dir))
    }

    /// Start a standalone `serve` log sink with custom limits and clock (for tests).
    pub fn start_with(cfg: ServeLogConfig) -> Self {
        Self::start_into(cfg, None)
    }

    fn start_into(cfg: ServeLogConfig, external_slot: Option<Arc<ServeLogSlot>>) -> Self {
        let cap = cfg.channel_capacity.max(1);
        let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(cap);

        let clear_on_drop = external_slot.is_some();
        let slot = external_slot.unwrap_or_else(|| Arc::new(ServeLogSlot::empty()));
        *slot.tx.write().unwrap_or_else(|e| e.into_inner()) = Some(tx);

        let stats = Arc::clone(&slot.stats);
        let handle = thread::Builder::new()
            .name("serve-log".to_string())
            .spawn(move || writer_loop(rx, cfg, stats))
            .ok();

        Self {
            slot,
            clear_on_drop,
            thread: handle,
        }
    }

    /// Queue a single log line without blocking.
    pub fn write_line(&self, line: &[u8]) {
        let guard = self.slot.tx.read().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = guard.as_ref() {
            send_or_count(tx, &self.slot.stats, line.to_vec());
        }
    }

    /// Returns a [`tracing_subscriber::fmt::MakeWriter`] targeting this sink.
    pub fn writer(&self) -> ServeLogMakeWriter {
        ServeLogMakeWriter {
            slot: Arc::clone(&self.slot),
        }
    }

    /// Number of lines dropped because the bounded queue was full (or writer exited).
    pub fn dropped(&self) -> u64 {
        self.slot.stats.dropped.load(Ordering::Relaxed)
    }

    /// Number of lines that failed to open or write to disk.
    pub fn io_errors(&self) -> u64 {
        self.slot.stats.io_errors.load(Ordering::Relaxed)
    }

    /// Flush all queued lines, stop the writer thread, and return final counters.
    pub fn shutdown(mut self) -> ServeLogStats {
        self.shutdown_inner();
        ServeLogStats {
            dropped: self.dropped(),
            io_errors: self.io_errors(),
        }
    }

    fn shutdown_inner(&mut self) {
        if self.clear_on_drop || self.thread.is_some() {
            *self.slot.tx.write().unwrap_or_else(|e| e.into_inner()) = None;
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ServeLog {
    fn drop(&mut self) {
        self.shutdown_inner();
    }
}

/// [`tracing_subscriber::fmt::MakeWriter`] for [`ServeLog`].
#[derive(Clone)]
pub struct ServeLogMakeWriter {
    slot: Arc<ServeLogSlot>,
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ServeLogMakeWriter {
    type Writer = LineWriter;

    fn make_writer(&'a self) -> Self::Writer {
        let tx = self.slot.tx.read().unwrap_or_else(|e| e.into_inner()).clone();
        match tx {
            Some(tx) => LineWriter(LineWriterInner::Active {
                buf: Vec::new(),
                tx,
                stats: Arc::clone(&self.slot.stats),
            }),
            None => LineWriter(LineWriterInner::Noop),
        }
    }
}

/// Per-event writer returned by [`ServeLogMakeWriter`].
pub struct LineWriter(LineWriterInner);

enum LineWriterInner {
    Noop,
    Active {
        buf: Vec<u8>,
        tx: SyncSender<Vec<u8>>,
        stats: Arc<Stats>,
    },
}

impl Write for LineWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if let LineWriterInner::Active { buf, .. } = &mut self.0 {
            buf.extend_from_slice(data);
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for LineWriter {
    fn drop(&mut self) {
        if let LineWriterInner::Active { buf, tx, stats } = &mut self.0
            && !buf.is_empty()
        {
            send_or_count(tx, stats, std::mem::take(buf));
        }
    }
}

fn send_or_count(tx: &SyncSender<Vec<u8>>, stats: &Stats, line: Vec<u8>) {
    match tx.try_send(line) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
            stats.dropped.fetch_add(1, Ordering::Relaxed);
            if !stats.warned_drop.swap(true, Ordering::Relaxed) {
                tracing::warn!("serve log: a line was dropped (queue full or writer gone)");
            }
        }
    }
}

struct OpenLogFile {
    days: i64,
    index: u32,
    size: u64,
    file: File,
}

struct Writer {
    cfg: ServeLogConfig,
    current: Option<OpenLogFile>,
}

impl Writer {
    fn new(cfg: ServeLogConfig) -> Self {
        Self { cfg, current: None }
    }

    fn write_line(&mut self, line: &[u8]) -> io::Result<()> {
        let today = utc_days((self.cfg.clock)());
        let extra = u64::from(!line.ends_with(b"\n"));
        let write_len = line.len() as u64 + extra;

        if let Some(cur) = self.current.as_ref() {
            if cur.days != today {
                self.current = None;
                self.open_for_day(today, 0)?;
            } else if cur.size >= self.cfg.file_limit_bytes
                || (cur.size > 0 && cur.size.saturating_add(write_len) > self.cfg.file_limit_bytes)
            {
                let next_idx = cur.index.saturating_add(1);
                self.current = None;
                self.open_for_day(today, next_idx)?;
            }
        } else {
            self.open_for_day(today, 0)?;
        }

        let Some(cur) = self.current.as_mut() else {
            return Err(io::Error::other("no open log file"));
        };

        let res = cur
            .file
            .write_all(line)
            .and_then(|()| {
                if extra > 0 {
                    cur.file.write_all(b"\n")
                } else {
                    Ok(())
                }
            })
            .and_then(|()| cur.file.flush());

        match res {
            Ok(()) => {
                cur.size = cur.size.saturating_add(write_len);
                Ok(())
            }
            Err(e) => {
                self.current = None;
                Err(e)
            }
        }
    }

    fn open_for_day(&mut self, today: i64, start_index: u32) -> io::Result<()> {
        std::fs::create_dir_all(&self.cfg.logs_dir)?;
        enforce_retention(&self.cfg, today);

        let date = format_date(today);
        let mut idx = start_index;
        loop {
            let path = log_file_path(&self.cfg.logs_dir, &date, idx);
            match std::fs::metadata(&path) {
                Ok(meta) => {
                    let len = meta.len();
                    if len < self.cfg.file_limit_bytes {
                        let file = OpenOptions::new().create(true).append(true).open(&path)?;
                        self.current = Some(OpenLogFile {
                            days: today,
                            index: idx,
                            size: len,
                            file,
                        });
                        return Ok(());
                    }
                    idx = idx
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("log file index overflow"))?;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    let file = OpenOptions::new().create(true).append(true).open(&path)?;
                    self.current = Some(OpenLogFile {
                        days: today,
                        index: idx,
                        size: 0,
                        file,
                    });
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
    }
}

fn writer_loop(rx: mpsc::Receiver<Vec<u8>>, cfg: ServeLogConfig, stats: Arc<Stats>) {
    let mut writer = Writer::new(cfg);
    // Create the folder and run startup retention even before the first line arrives.
    let today = utc_days((writer.cfg.clock)());
    if writer.open_for_day(today, 0).is_err() {
        stats.io_errors.fetch_add(1, Ordering::Relaxed);
        if !stats.warned_io.swap(true, Ordering::Relaxed) {
            tracing::warn!("serve log: cannot open log file; discarding log lines");
        }
    }

    while let Ok(line) = rx.recv() {
        if writer.write_line(&line).is_err() {
            stats.io_errors.fetch_add(1, Ordering::Relaxed);
            if !stats.warned_io.swap(true, Ordering::Relaxed) {
                tracing::warn!("serve log: cannot write log file; discarding log lines");
            }
        }
    }
}

fn log_file_path(dir: &Path, date: &str, index: u32) -> PathBuf {
    if index == 0 {
        dir.join(format!("gateway-{date}.log"))
    } else {
        dir.join(format!("gateway-{date}.{index}.log"))
    }
}

fn enforce_retention(cfg: &ServeLogConfig, today: i64) {
    let Ok(entries) = std::fs::read_dir(&cfg.logs_dir) else {
        return;
    };

    let mut kept: Vec<(i64, u32, PathBuf, u64)> = Vec::new();
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else { continue };
        if !ft.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else { continue };
        let Some((days, index)) = parse_log_filename(name_str) else {
            continue;
        };

        let path = entry.path();
        if today - days > cfg.age_limit_days {
            let _ = std::fs::remove_file(&path);
            continue;
        }

        let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
        kept.push((days, index, path, size));
    }

    let mut total: u64 = kept.iter().map(|(_, _, _, s)| *s).sum();
    if total <= cfg.total_limit_bytes {
        return;
    }

    kept.sort_by_key(|(days, index, _, _)| (*days, *index));
    for (_, _, path, size) in kept {
        if total <= cfg.total_limit_bytes {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            total = total.saturating_sub(size);
        }
    }
}

/// Parses `gateway-YYYY-MM-DD.log` (index `0`) or `gateway-YYYY-MM-DD.<index>.log` (index `>= 1`).
pub fn parse_log_filename(name: &str) -> Option<(i64, u32)> {
    let inner = name.strip_prefix("gateway-")?.strip_suffix(".log")?;
    let (date_part, index) = if inner.len() == 10 {
        (inner, 0)
    } else {
        let (d, rest) = inner.split_at(10);
        let idx_str = rest.strip_prefix('.')?;
        if idx_str.is_empty() || idx_str.starts_with('0') || !idx_str.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let idx: u32 = idx_str.parse().ok()?;
        if idx == 0 {
            return None;
        }
        (d, idx)
    };

    let days = parse_date_days(date_part)?;
    Some((days, index))
}

fn parse_date_days(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    if !bytes[..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let y: i64 = s[..4].parse().ok()?;
    let m: u32 = s[5..7].parse().ok()?;
    let d: u32 = s[8..10].parse().ok()?;
    days_from_civil(y, m, d)
}

pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> Option<i64> {
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400) as u64;
    let m_adj = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + (d as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    if crate::outcome::civil_from_days(days) == (y, m, d) {
        Some(days)
    } else {
        None
    }
}

fn utc_days(t: SystemTime) -> i64 {
    let secs = t.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs();
    (secs / 86_400) as i64
}

fn format_date(days: i64) -> String {
    let (y, m, d) = crate::outcome::civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_log_filename_matches_exact_pattern_only() {
        let d = days_from_civil(2026, 12, 12).unwrap();
        assert_eq!(parse_log_filename("gateway-2026-12-12.log"), Some((d, 0)));
        assert_eq!(parse_log_filename("gateway-2026-12-12.1.log"), Some((d, 1)));
        assert_eq!(parse_log_filename("gateway-2026-12-12.12.log"), Some((d, 12)));

        assert_eq!(parse_log_filename("gateway-2026-12-12.0.log"), None);
        assert_eq!(parse_log_filename("gateway-2026-12-12.01.log"), None);
        assert_eq!(parse_log_filename("gateway-2026-02-30.log"), None);
        assert_eq!(parse_log_filename("gateway-2026-12-12.log.bak"), None);
        assert_eq!(parse_log_filename("gateway-2026-12-12..log"), None);
        assert_eq!(parse_log_filename("gateway-2026-12-12.txt"), None);
        assert_eq!(parse_log_filename("outcomes-2026-12-12.jsonl"), None);
        assert_eq!(parse_log_filename("gateway.log"), None);
    }
}
