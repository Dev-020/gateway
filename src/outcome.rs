//! The outcome log: one JSON line per finished turn, so routing can be tuned from evidence.
//!
//! - Records live in `<data-dir>/logs/outcomes-YYYY-MM-DD.jsonl`, the date being the UTC day of
//!   the record's `ts`.
//! - One writer task owns the file and receives records over a bounded channel. A full channel
//!   drops the record (counted, warned once); an I/O error drops it too. A turn never waits for
//!   the log and never fails because of it.
//! - **Never stored:** message content, tool-call names or arguments, system prompts, permission
//!   paths, agent error text (error *codes* only), tokens, keys, the raw conversation key.
//! - Why an agent attempt failed is one of the fixed codes of [`failure_code`].
//! - Nothing in this file goes to tracing but two content-free warnings.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

/// How many records may wait for the writer.
pub const CHANNEL_CAPACITY: usize = 1024;

/// The route a turn was given first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteInfo {
    pub agent: String,
    pub reason: String,
    pub moved_pin: bool,
    #[serde(rename = "override")]
    pub override_: bool,
}

/// Token counts the agent reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageInfo {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// One finished turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutcomeRecord {
    /// RFC 3339, UTC, milliseconds.
    pub ts: String,
    pub profile: String,
    /// The first 16 hex characters of SHA-256 of the conversation key.
    pub conversation: String,
    /// The branch's id within the conversation.
    pub branch: u32,
    /// 1-based count of turns on the branch, failed ones included.
    pub turn: u64,
    /// `null` when no agent could be chosen.
    pub route: Option<RouteInfo>,
    pub escalated_to: Option<String>,
    /// The agent that produced the final result (`null` if none was chosen).
    pub agent: Option<String>,
    pub generation: Option<u64>,
    /// `"delta"` or `"rebuilt"`; `null` if the turn never reached an agent.
    pub history: Option<String>,
    pub latency_ms: u64,
    pub first_byte_ms: Option<u64>,
    pub usage: Option<UsageInfo>,
    /// `text`, `tool_calls`, `error`, `cancelled` or `superseded`.
    pub result: String,
    pub error_code: Option<String>,
    /// Why the turn's first failed agent attempt failed (a [`failure_code`]); `null` if none did.
    #[serde(default)]
    pub failure: Option<String>,
    pub repair_turn: bool,
    pub tool_calls: u64,
    pub streaming: bool,
    pub media: Vec<String>,
}

/// A failed agent attempt, as [`failure_code`] reads it. The text is looked at, never kept.
#[derive(Clone, Copy)]
pub enum Failure<'a> {
    /// The supervisor's start timeout.
    StartTimeout,
    /// The agent could not be started.
    StartFailed(&'a str),
    /// The agent failed during a turn.
    Agent(&'a str),
}

/// A code, the HTTP statuses that mean it and the phrases (lower case) that mean it.
type FailureRule = (&'static str, &'static [&'static str], &'static [&'static str]);

/// In order of precedence: the first rule that matches wins.
const FAILURE_RULES: &[FailureRule] = &[
    ("tool_call_malformed", &[], &["malformed_function_call"]),
    (
        "auth",
        &["401", "403"],
        &[
            "unauthorized",
            "forbidden",
            "invalid api key",
            "not logged in",
            "authentication",
            "failed to authenticate",
            "oauth session expired",
        ],
    ),
    (
        "quota",
        &["402"],
        &[
            "quota",
            "insufficient",
            "credits",
            "billing",
            "resource_exhausted",
            "daily limit",
        ],
    ),
    (
        "rate_limit",
        &["429"],
        &["rate limit", "rate_limit", "too many requests"],
    ),
    (
        "context_length",
        &[],
        &[
            "context length",
            "context_length",
            "context window",
            "too many tokens",
            "prompt is too long",
        ],
    ),
    (
        "process_exited",
        &[],
        &[
            "process exited",
            "process closed",
            "exited mid-turn",
            "exited before ready",
        ],
    ),
    (
        "provider_error",
        &["500", "502", "503", "504", "529"],
        &[
            "overloaded",
            "internal server error",
            "bad gateway",
            "service unavailable",
        ],
    ),
    (
        "network",
        &[],
        &[
            "timed out",
            "timeout",
            "connection",
            "network",
            "dns",
            "econn",
            "enotfound",
            "fetch failed",
        ],
    ),
];

/// The one fixed code for a failure. Error text can quote the request, so the code is all that is
/// ever logged or stored.
pub fn failure_code(failure: Failure<'_>) -> &'static str {
    let (text, start) = match failure {
        Failure::StartTimeout => return "start_timeout",
        Failure::StartFailed(text) => (text, true),
        Failure::Agent(text) => (text, false),
    };
    let text = text.to_ascii_lowercase();
    FAILURE_RULES
        .iter()
        // A failed start stays one unless the account is the reason.
        .filter(|(code, ..)| !start || matches!(*code, "auth" | "quota" | "rate_limit"))
        .find(|(_, statuses, phrases)| {
            statuses.iter().any(|s| has_whole_number(&text, s)) || phrases.iter().any(|p| text.contains(p))
        })
        .map_or(if start { "start_failed" } else { "other" }, |(code, ..)| code)
}

/// `number` stands on its own in `text`: not inside a longer number (`1429`, `1,429`, `4.290`) or
/// a word such as a request id.
fn has_whole_number(text: &str, number: &str) -> bool {
    let bytes = text.as_bytes();
    text.match_indices(number).any(|(at, _)| {
        let joined_before = match &bytes[..at] {
            [.., c] if c.is_ascii_alphanumeric() => true,
            [.., digit, b'.' | b','] => digit.is_ascii_digit(),
            _ => false,
        };
        let joined_after = match &bytes[at + number.len()..] {
            [c, ..] if c.is_ascii_alphanumeric() => true,
            [b'.' | b',', digit, ..] => digit.is_ascii_digit(),
            _ => false,
        };
        !joined_before && !joined_after
    })
}

type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

#[derive(Default)]
struct Stats {
    dropped: AtomicU64,
    io_errors: AtomicU64,
    warned_drop: AtomicBool,
    warned_io: AtomicBool,
}

/// A handle to the outcome log. Cheap to clone; a disabled one drops everything silently.
#[derive(Clone)]
pub struct OutcomeLog {
    tx: Option<mpsc::Sender<OutcomeRecord>>,
    stats: Arc<Stats>,
    clock: Clock,
}

fn system_clock() -> Clock {
    Arc::new(SystemTime::now)
}

impl OutcomeLog {
    /// A log that writes nothing.
    pub fn disabled() -> Self {
        Self {
            tx: None,
            stats: Arc::new(Stats::default()),
            clock: system_clock(),
        }
    }

    /// Start the writer for `logs_dir` (created now). With `enabled == false`, outside a tokio
    /// runtime, or if the folder cannot be made, nothing is written (the last two warn).
    pub fn start(logs_dir: &Path, enabled: bool) -> Self {
        Self::start_with(logs_dir, enabled, system_clock(), CHANNEL_CAPACITY)
    }

    /// [`OutcomeLog::start`] with a clock and a channel capacity.
    pub fn start_with(logs_dir: &Path, enabled: bool, clock: Clock, capacity: usize) -> Self {
        let mut log = Self::disabled();
        log.clock = clock;
        if !enabled {
            return log;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!("outcome log disabled: no async runtime");
            return log;
        };
        if let Err(e) = std::fs::create_dir_all(logs_dir) {
            tracing::warn!(
                "outcome log disabled: cannot create '{}': {e}",
                logs_dir.display()
            );
            return log;
        }
        let (tx, rx) = mpsc::channel(capacity.max(1));
        log.tx = Some(tx);
        runtime.spawn(writer_task(rx, logs_dir.to_path_buf(), log.stats.clone()));
        log
    }

    /// A log whose records go to `tx` and nowhere else (for tests of a full channel).
    pub fn with_sender(tx: mpsc::Sender<OutcomeRecord>) -> Self {
        let mut log = Self::disabled();
        log.tx = Some(tx);
        log
    }

    pub fn is_enabled(&self) -> bool {
        self.tx.is_some()
    }

    /// The clock's now, as RFC 3339 UTC with milliseconds.
    pub fn now_rfc3339(&self) -> String {
        format_rfc3339_ms((self.clock)())
    }

    /// Queue a record. Never waits and never fails: a full channel drops the record.
    pub fn record(&self, rec: OutcomeRecord) {
        let Some(tx) = &self.tx else { return };
        if tx.try_send(rec).is_err() {
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
            if !self.stats.warned_drop.swap(true, Ordering::Relaxed) {
                tracing::warn!("outcome log: a record was dropped (queue full or writer gone)");
            }
        }
    }

    /// Records dropped so far (full channel).
    pub fn dropped(&self) -> u64 {
        self.stats.dropped.load(Ordering::Relaxed)
    }

    /// Records the writer could not write.
    pub fn io_errors(&self) -> u64 {
        self.stats.io_errors.load(Ordering::Relaxed)
    }
}

/// The file of the record's day, kept open until the date changes.
struct DayFile {
    date: String,
    file: File,
}

struct Writer {
    dir: PathBuf,
    current: Option<DayFile>,
}

/// Open a day file for appending, after cutting off a torn tail: anything after the last `\n`
/// is a partial line (a crash, or a write that failed half way) and would swallow the next record.
fn open_day_file(path: &Path) -> io::Result<File> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let bytes = std::fs::read(path)?;
    let keep = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    if keep < bytes.len() {
        file.set_len(keep as u64)?;
    }
    file.seek(SeekFrom::Start(keep as u64))?;
    Ok(file)
}

impl Writer {
    fn write(&mut self, date: &str, line: &[u8]) -> io::Result<()> {
        let path = self.dir.join(format!("outcomes-{date}.jsonl"));
        // A folder or file removed while we run: the handle would write into nothing.
        if self.current.is_some() && !path.exists() {
            self.current = None;
        }
        if self.current.as_ref().is_none_or(|c| c.date != date) {
            std::fs::create_dir_all(&self.dir)?;
            let file = open_day_file(&path)?;
            self.current = Some(DayFile {
                date: date.to_string(),
                file,
            });
        }
        let Some(cur) = self.current.as_mut() else {
            return Err(io::Error::other("no open file"));
        };
        let res = cur.file.write_all(line).and_then(|()| cur.file.flush());
        if res.is_err() {
            self.current = None;
        }
        res
    }
}

async fn writer_task(mut rx: mpsc::Receiver<OutcomeRecord>, dir: PathBuf, stats: Arc<Stats>) {
    let mut writer = Some(Writer { dir, current: None });
    while let Some(rec) = rx.recv().await {
        let date: String = rec.ts.chars().take(10).collect();
        let mut line = match serde_json::to_vec(&rec) {
            Ok(l) => l,
            Err(_) => {
                stats.io_errors.fetch_add(1, Ordering::Relaxed);
                continue;
            }
        };
        line.push(b'\n');
        let Some(mut w) = writer.take() else { break };
        // A small blocking write, kept off the async workers.
        let joined = tokio::task::spawn_blocking(move || {
            let res = w.write(&date, &line);
            (w, res)
        })
        .await;
        match joined {
            Ok((w, res)) => {
                writer = Some(w);
                if res.is_err() {
                    stats.io_errors.fetch_add(1, Ordering::Relaxed);
                    if !stats.warned_io.swap(true, Ordering::Relaxed) {
                        tracing::warn!("outcome log: a record could not be written");
                    }
                }
            }
            Err(_) => break,
        }
    }
}

/// Read a log file. Blank lines are skipped. A last line that does not parse (a torn write after
/// a crash) is skipped; a bad line before it is an error.
pub fn read_outcomes(path: &Path) -> io::Result<Vec<OutcomeRecord>> {
    let bytes = std::fs::read(path)?;
    // Bytes, not text: a tail torn inside a UTF-8 character is a torn line like any other.
    let lines: Vec<(usize, &[u8])> = bytes
        .split(|b| *b == b'\n')
        .map(|l| l.strip_suffix(b"\r").unwrap_or(l))
        .enumerate()
        .filter(|(_, l)| !l.iter().all(u8::is_ascii_whitespace))
        .collect();
    let mut out = Vec::with_capacity(lines.len());
    for (i, (no, line)) in lines.iter().enumerate() {
        match serde_json::from_slice::<OutcomeRecord>(line) {
            Ok(rec) => out.push(rec),
            Err(_) if i + 1 == lines.len() => {}
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: line {}: {e}", path.display(), no + 1),
                ));
            }
        }
    }
    Ok(out)
}

/// Milliseconds since the Unix epoch (0 for a time before it).
fn epoch_millis(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

/// Days since 1970-01-01 to (year, month, day) in the proleptic Gregorian calendar.
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097); // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// `2026-11-12T08:30:00.123Z`.
pub fn format_rfc3339_ms(t: SystemTime) -> String {
    let ms = epoch_millis(t);
    let secs = ms / 1000;
    let (y, m, d) = civil_from_days((secs / 86_400) as i64);
    let rem = secs % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        ms % 1000
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64, ms: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(secs * 1000 + ms)
    }

    #[test]
    fn days_to_civil_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(59), (1970, 3, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(11_017), (2000, 3, 1));
        assert_eq!(civil_from_days(20_000), (2024, 10, 4));
        assert_eq!(civil_from_days(20_485), (2026, 2, 1));
        assert_eq!(civil_from_days(47_482), (2100, 1, 1));
        assert_eq!(civil_from_days(20_769), (2026, 11, 12));
    }

    #[test]
    fn rfc3339_formats_with_milliseconds() {
        assert_eq!(format_rfc3339_ms(at(0, 0)), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            format_rfc3339_ms(at(20_769 * 86_400 + 3_661, 7)),
            "2026-11-12T01:01:01.007Z"
        );
        assert_eq!(
            format_rfc3339_ms(at(20_769 * 86_400 + 86_399, 999)),
            "2026-11-12T23:59:59.999Z"
        );
        assert_eq!(
            format_rfc3339_ms(at(20_770 * 86_400, 0)),
            "2026-11-13T00:00:00.000Z"
        );
    }

    #[test]
    fn a_time_before_the_epoch_is_the_epoch() {
        assert_eq!(
            format_rfc3339_ms(UNIX_EPOCH - Duration::from_secs(5)),
            "1970-01-01T00:00:00.000Z"
        );
    }

    #[test]
    fn a_failed_write_is_cut_off_before_the_next_append() {
        let dir = std::env::temp_dir().join(format!("outcome-unit-{}-{}", std::process::id(), line!()));
        std::fs::create_dir_all(&dir).expect("dir");
        let file = dir.join("outcomes-2026-11-12.jsonl");
        std::fs::write(&file, b"{\"a\":1}\n{\"par").expect("seed a torn tail");
        let mut w = Writer {
            dir: dir.clone(),
            // A handle that cannot write: the failed write of a full disk, in miniature.
            current: Some(DayFile {
                date: "2026-11-12".to_string(),
                file: File::open(&file).expect("read-only"),
            }),
        };
        assert!(w.write("2026-11-12", b"{\"b\":2}\n").is_err());
        assert!(w.current.is_none(), "a failed write drops the handle");
        w.write("2026-11-12", b"{\"b\":2}\n").expect("reopens");
        assert_eq!(std::fs::read(&file).expect("read"), b"{\"a\":1}\n{\"b\":2}\n");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
