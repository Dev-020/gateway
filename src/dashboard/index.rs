//! A bounded index of the newest traffic records, read incrementally.
//!
//! A refresh reads only what was appended since the last one. The index keeps each record's
//! summary and where its line is, never the bodies.
//!
//! Retention rewrites the newest day file without its oldest lines, at the size limit once per
//! record. That is followed from the ids: the file's new first record says how much was cut, so
//! nothing is read twice. A file changed in any other way is read again from its start.
//!
//! Every method blocks on the file system: call it from `spawn_blocking`.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::PathBuf;

use serde::Deserialize;

use crate::traffic::{AttemptRecord, TrafficRecord, TrafficToolCall, TrafficUsage, parse_traffic_filename};

/// The newest records that can be listed and opened.
pub const MAX_INDEXED: usize = 5000;
/// The most tool calls kept per record.
const MAX_TOOL_CALLS: usize = 64;
/// How much of a file's start identifies it: it holds the first record's id.
const HEAD_BYTES: usize = 64;

/// A record without its bodies (they are skipped while parsing).
#[derive(Debug, Clone, Deserialize)]
pub struct Summary {
    pub id: String,
    pub ts: String,
    pub profile: String,
    pub conversation: Option<String>,
    pub model: Option<String>,
    pub answered_by: Option<String>,
    pub status: String,
    pub http_status: Option<u16>,
    pub duration_ms: u64,
    pub stream: bool,
    pub usage: Option<TrafficUsage>,
    pub finish_reason: Option<String>,
    #[serde(default)]
    pub tool_calls: Vec<TrafficToolCall>,
    pub truncated: bool,
}

/// Offsets are positions in the file as it was first read: `base` bytes have been trimmed off its
/// front since, so a line now starts at `offset - base`.
struct Entry {
    summary: Summary,
    file: String,
    offset: u64,
    len: u64,
}

#[derive(Default)]
struct FileState {
    base: u64,
    read_to: u64,
    head: Vec<u8>,
    /// Every line read, indexed or not: its id and offset (16 bytes a record).
    lines: VecDeque<(u64, u64)>,
    /// Offsets of parsed request lines currently on disk in this file (never attempts).
    request_offsets: VecDeque<u64>,
}

/// The first 16 hex characters of the id a record line starts with (request or attempt).
fn id_key(line: &[u8]) -> Option<u64> {
    let hex = line
        .strip_prefix(b"{\"id\":\"tr_")
        .or_else(|| line.strip_prefix(b"{\"kind\":\"attempt\",\"id\":\"at_"))
        .or_else(|| line.strip_prefix(b"{\"kind\":\"request\",\"id\":\"tr_"))?
        .get(..16)?;
    u64::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
}

#[derive(Clone)]
struct AttemptLoc {
    file: String,
    offset: u64,
    len: u64,
    n: u32,
}

#[derive(Deserialize)]
struct AttemptIndexMeta {
    #[serde(default)]
    parent: Option<String>,
    #[serde(default)]
    n: u32,
}

#[derive(Deserialize)]
struct KindOnly {
    #[serde(default)]
    kind: Option<String>,
}

/// The index of one traffic folder.
pub struct TrafficIndex {
    dir: PathBuf,
    files: BTreeMap<String, FileState>,
    /// In the order read: oldest first.
    entries: VecDeque<Entry>,
    /// Indexed attempts grouped by parent `tr_…` ID (never counted against `MAX_INDEXED`).
    attempts: HashMap<String, Vec<AttemptLoc>>,
    evicted: bool,
    size_bytes: u64,
}

impl TrafficIndex {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            files: BTreeMap::new(),
            entries: VecDeque::new(),
            attempts: HashMap::new(),
            evicted: false,
            size_bytes: 0,
        }
    }

    /// The summaries, in the order they were written.
    pub fn summaries(&self) -> impl DoubleEndedIterator<Item = &Summary> {
        self.entries.iter().map(|e| &e.summary)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether older records exist on disk that the index no longer holds.
    pub fn has_older(&self) -> bool {
        self.evicted
    }

    /// The size of the traffic files at the last refresh.
    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    fn forget(&mut self, file: &str) {
        self.files.remove(file);
        self.entries.retain(|e| e.file != file);
        self.attempts.retain(|_, locs| {
            locs.retain(|l| l.file != file);
            !locs.is_empty()
        });
    }

    /// Bring the index up to date with the folder.
    pub fn refresh(&mut self) {
        let mut names: Vec<String> = std::fs::read_dir(&self.dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
                    .filter_map(|e| e.file_name().into_string().ok())
                    .filter(|n| parse_traffic_filename(n).is_some())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();

        let gone: Vec<String> = self
            .files
            .keys()
            .filter(|n| !names.contains(n))
            .cloned()
            .collect();
        for name in gone {
            self.forget(&name);
        }

        let mut size = 0;
        for name in names {
            match self.read_file(&name) {
                Ok(len) => size += len,
                Err(_) => self.forget(&name),
            }
        }
        self.size_bytes = size;
        let total_requests: usize = self.files.values().map(|f| f.request_offsets.len()).sum();
        self.evicted = total_requests > self.entries.len();
    }

    /// Whether `file` is what was read before with whole lines cut off its front (and perhaps more
    /// appended); if so the offsets are moved and the cut records forgotten.
    fn follow_trim(&mut self, name: &str, file: &mut File, head: &[u8], len: u64) -> io::Result<bool> {
        let Some(state) = self.files.get_mut(name) else {
            return Ok(false);
        };
        let Some(key) = id_key(head) else {
            return Ok(false);
        };
        let Some(first) = state.lines.iter().position(|(k, _)| *k == key) else {
            return Ok(false);
        };
        let base = state.lines[first].1;
        let read = state.read_to - base;
        if base <= state.base || read > len {
            return Ok(false);
        }
        // What was read must still end where a line ends.
        let mut last = [0u8];
        file.seek(SeekFrom::Start(read - 1))?;
        file.read_exact(&mut last)?;
        if last != *b"\n" {
            return Ok(false);
        }
        state.lines.drain(..first);
        while state.request_offsets.front().is_some_and(|&o| o < base) {
            state.request_offsets.pop_front();
        }
        state.base = base;
        state.head = head.to_vec();
        self.entries.retain(|e| e.file != name || e.offset >= base);
        self.attempts.retain(|_, locs| {
            locs.retain(|l| l.file != name || l.offset >= base);
            !locs.is_empty()
        });
        Ok(true)
    }

    /// Index what was appended to `name`; returns its size.
    fn read_file(&mut self, name: &str) -> io::Result<u64> {
        let mut file = File::open(self.dir.join(name))?;
        let len = file.metadata()?.len();
        let mut head = Vec::with_capacity(HEAD_BYTES);
        (&mut file).take(HEAD_BYTES as u64).read_to_end(&mut head)?;

        if let Some(state) = self.files.get(name)
            && (len < state.read_to - state.base || !head.starts_with(&state.head))
            && !self.follow_trim(name, &mut file, &head, len)?
        {
            self.forget(name);
        }
        let (base, mut offset) = self.files.get(name).map_or((0, 0), |s| (s.base, s.read_to));
        let mut lines = Vec::new();
        let mut req_offsets = Vec::new();
        if len > offset - base {
            file.seek(SeekFrom::Start(offset - base))?;
            let mut reader = BufReader::new(file.take(len - (offset - base)));
            let mut line = Vec::new();
            loop {
                line.clear();
                let n = reader.read_until(b'\n', &mut line)?;
                // A line without its newline is still being written: read it next time.
                if n == 0 || line.last() != Some(&b'\n') {
                    break;
                }
                if let Some(key) = id_key(&line) {
                    lines.push((key, offset));
                }
                let kind = serde_json::from_slice::<KindOnly>(&line)
                    .ok()
                    .and_then(|k| k.kind);
                if matches!(kind.as_deref(), None | Some("request"))
                    && let Ok(mut summary) = serde_json::from_slice::<Summary>(&line)
                {
                    summary.tool_calls.truncate(MAX_TOOL_CALLS);
                    req_offsets.push(offset);
                    self.entries.push_back(Entry {
                        summary,
                        file: name.to_string(),
                        offset,
                        len: n as u64,
                    });
                    if self.entries.len() > MAX_INDEXED
                        && let Some(evicted) = self.entries.pop_front()
                    {
                        self.attempts.remove(&evicted.summary.id);
                        self.evicted = true;
                    }
                } else if kind.as_deref() == Some("attempt")
                    && let Ok(meta) = serde_json::from_slice::<AttemptIndexMeta>(&line)
                    && let Some(parent) = meta.parent
                {
                    self.attempts.entry(parent).or_default().push(AttemptLoc {
                        file: name.to_string(),
                        offset,
                        len: n as u64,
                        n: meta.n,
                    });
                }
                offset += n as u64;
            }
        }
        let state = self.files.entry(name.to_string()).or_default();
        state.read_to = offset;
        state.head = head;
        state.lines.extend(lines);
        state.request_offsets.extend(req_offsets);
        Ok(len)
    }

    /// The full stored record with this id. The id is only compared, never used as a path.
    pub fn record(&mut self, id: &str) -> Option<TrafficRecord> {
        self.record_with_attempts(id).map(|(record, _)| record)
    }

    /// The full stored record with this id and all stored attempts whose `parent` matches, ordered by `n`.
    pub fn record_with_attempts(&mut self, id: &str) -> Option<(TrafficRecord, Vec<AttemptRecord>)> {
        for _ in 0..2 {
            self.refresh();
            let entry = self.entries.iter().rev().find(|e| e.summary.id == id)?;
            let file = entry.file.clone();
            let (offset, len) = (entry.offset, entry.len);
            let Ok(record) = self.read_at(&file, offset, len) else {
                self.forget(&file);
                continue;
            };
            if record.id != id {
                self.forget(&file);
                continue;
            }
            let mut locs = self.attempts.get(id).cloned().unwrap_or_default();
            locs.sort_by_key(|l| l.n);
            let mut attempts = Vec::with_capacity(locs.len());
            let mut seen = HashSet::with_capacity(locs.len());
            let mut retry_file = None;
            for loc in locs {
                match self.read_line_at::<AttemptRecord>(&loc.file, loc.offset, loc.len) {
                    Ok(att) if att.parent.as_deref() == Some(id) => {
                        if seen.insert(att.id.clone()) {
                            attempts.push(att);
                        }
                    }
                    _ => {
                        retry_file = Some(loc.file);
                        break;
                    }
                }
            }
            if let Some(bad_file) = retry_file {
                self.forget(&bad_file);
                continue;
            }
            attempts.sort_by(|a, b| {
                a.n.cmp(&b.n)
                    .then_with(|| a.ts.cmp(&b.ts))
                    .then_with(|| a.id.cmp(&b.id))
            });
            return Some((record, attempts));
        }
        None
    }

    fn read_at(&self, file: &str, offset: u64, len: u64) -> io::Result<TrafficRecord> {
        self.read_line_at(file, offset, len)
    }

    fn read_line_at<T: serde::de::DeserializeOwned>(
        &self,
        file: &str,
        offset: u64,
        len: u64,
    ) -> io::Result<T> {
        let base = self.files.get(file).map_or(0, |s| s.base);
        let mut f = File::open(self.dir.join(file))?;
        f.seek(SeekFrom::Start(offset - base))?;
        let mut line = Vec::new();
        f.take(len).read_to_end(&mut line)?;
        serde_json::from_slice(&line).map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(id: &str, pad: usize) -> String {
        format!(
            "{{\"id\":\"{id}\",\"ts\":\"2026-12-17T12:00:00.000Z\",\"profile\":\"p\",\"conversation\":null,\
             \"model\":null,\"answered_by\":null,\"status\":\"ok\",\"http_status\":200,\"duration_ms\":1,\
             \"stream\":false,\"usage\":null,\"finish_reason\":null,\"tool_calls\":[],\"request\":\"{}\",\
             \"reply\":null,\"error\":null,\"truncated\":false}}\n",
            "x".repeat(pad)
        )
    }

    /// A record id of the real shape whose number is `n`.
    fn id(n: usize) -> String {
        format!("tr_{n:016x}00000000")
    }

    fn rec(n: usize, pad: usize) -> String {
        line(&id(n), pad)
    }

    fn ids(index: &TrafficIndex) -> Vec<String> {
        index.summaries().map(|s| s.id.clone()).collect()
    }

    #[test]
    fn reads_appends_and_notices_trims_clears_and_torn_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("2026-12-17.jsonl");
        let mut index = TrafficIndex::new(dir.path().to_path_buf());
        index.refresh();
        assert!(index.is_empty());

        std::fs::write(&path, rec(1, 10) + &rec(2, 10) + "{\"id\":\"par").unwrap();
        index.refresh();
        assert_eq!(ids(&index), [id(1), id(2)]);

        // The torn line is finished and more follows.
        std::fs::write(&path, rec(1, 10) + &rec(2, 10) + &rec(3, 10)).unwrap();
        index.refresh();
        assert_eq!(ids(&index), [id(1), id(2), id(3)]);

        // Trimmed from the front and grown past the old length. Record 3 is spoiled to show that
        // what was already read is not read again.
        let spoiled = "#".repeat(rec(3, 10).len() - 1) + "\n";
        std::fs::write(&path, rec(2, 10) + &spoiled + &rec(4, 4000)).unwrap();
        index.refresh();
        assert_eq!(ids(&index), [id(2), id(3), id(4)]);
        assert_eq!(index.record(&id(2)).unwrap().id, id(2));
        assert_eq!(index.record(&id(4)).unwrap().id, id(4));
        assert!(index.record(&id(1)).is_none());

        // Trimmed again, to a shorter file.
        std::fs::write(&path, rec(4, 4000)).unwrap();
        index.refresh();
        assert_eq!(ids(&index), [id(4)]);
        assert_eq!(index.record(&id(4)).unwrap().id, id(4));

        // Replaced by something else: read from the start.
        std::fs::write(&path, rec(9, 10) + &rec(10, 10)).unwrap();
        index.refresh();
        assert_eq!(ids(&index), [id(9), id(10)]);

        // Cleared.
        std::fs::remove_file(&path).unwrap();
        index.refresh();
        assert!(index.is_empty());
        assert_eq!(index.size_bytes(), 0);
    }

    #[test]
    fn keeps_only_the_newest_records() {
        let dir = tempfile::tempdir().unwrap();
        let text: String = (0..MAX_INDEXED + 3).map(|i| rec(i, 0)).collect();
        std::fs::write(dir.path().join("2026-12-17.jsonl"), text).unwrap();
        let mut index = TrafficIndex::new(dir.path().to_path_buf());
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED);
        assert!(index.has_older());
        assert_eq!(index.summaries().next().unwrap().id, id(3));
        // A trim that cuts only records the index no longer holds is still followed.
        let kept: String = (2..MAX_INDEXED + 3).map(|i| rec(i, 0)).collect();
        std::fs::write(dir.path().join("2026-12-17.jsonl"), kept).unwrap();
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED);
        assert_eq!(index.record(&id(3)).unwrap().id, id(3));
    }

    fn attempt_line(n: usize, ord: u32, parent: Option<&str>) -> String {
        let p = parent.map_or_else(|| "null".to_string(), |s| format!("\"{s}\""));
        format!(
            "{{\"kind\":\"attempt\",\"id\":\"at_{n:016x}00000000\",\"parent\":{p},\
             \"ts\":\"2026-12-18T12:00:00.000Z\",\"n\":{ord},\"target\":{{\"tier\":\"agent\",\
             \"name\":\"fake\",\"model\":\"orion\"}},\"status\":\"ok\",\"failure\":null,\
             \"message\":null,\"took_over_by\":null,\"first_byte_ms\":1,\"duration_ms\":2,\
             \"sent\":null,\"received\":null,\"usage\":null,\"finish_reason\":\"stop\",\
             \"truncated\":false}}\n"
        )
    }

    #[test]
    fn attempt_lines_do_not_parse_as_client_summary_and_do_not_consume_5000_limit() {
        let att = attempt_line(1, 1, Some(&id(1)));
        assert!(
            serde_json::from_str::<crate::traffic::TrafficRecord>(att.trim()).is_err(),
            "attempt line must not parse as TrafficRecord"
        );
        assert!(
            serde_json::from_str::<Summary>(att.trim()).is_err(),
            "attempt line must not parse as Summary"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("2026-12-18.jsonl");
        let mut text = String::new();
        for i in 0..MAX_INDEXED {
            text.push_str(&attempt_line(i, 1, Some(&id(i))));
            text.push_str(&rec(i, 0));
        }
        std::fs::write(&path, &text).unwrap();
        let mut index = TrafficIndex::new(dir.path().to_path_buf());
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED);
        assert!(!index.has_older(), "5,000 limit must count requests only");

        // Trimming onto an attempt line at the front is still followed cleanly.
        let cut_pos = text.find(&rec(0, 0)).unwrap() + rec(0, 0).len();
        std::fs::write(&path, &text[cut_pos..]).unwrap();
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED - 1);
        assert_eq!(index.record(&id(1)).unwrap().id, id(1));
    }

    #[test]
    fn record_with_attempts_orders_by_n_filters_by_parent_and_follows_trim_and_clear() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("2026-12-18.jsonl");
        // Write attempts for id(2) out of order (n=3, n=1, n=2), plus another parent and orphan.
        let p2 = id(2);
        let p3 = id(3);
        let body = format!(
            "{}{}{}{}{}{}{}",
            attempt_line(1, 1, Some(&id(1))),
            rec(1, 0),
            attempt_line(2, 3, Some(&p2)),
            attempt_line(3, 1, Some(&p2)),
            attempt_line(4, 1, None),
            attempt_line(5, 2, Some(&p2)),
            rec(2, 0),
        );
        std::fs::write(&path, &body).unwrap();
        let mut index = TrafficIndex::new(dir.path().to_path_buf());
        let (rec2, atts2) = index.record_with_attempts(&p2).expect("record 2");
        assert_eq!(rec2.id, p2);
        let ns: Vec<u32> = atts2.iter().map(|a| a.n).collect();
        assert_eq!(ns, vec![1, 2, 3]);
        assert!(atts2.iter().all(|a| a.parent.as_deref() == Some(p2.as_str())));

        // Add record 3 across another day file and trim record 1 + its attempt off the front.
        std::fs::write(
            dir.path().join("2026-12-19.jsonl"),
            format!("{}{}", attempt_line(6, 1, Some(&p3)), rec(3, 0)),
        )
        .unwrap();
        let cut = body.find(&rec(1, 0)).unwrap() + rec(1, 0).len();
        std::fs::write(&path, &body[cut..]).unwrap();
        assert!(index.record_with_attempts(&id(1)).is_none());
        assert_eq!(index.record_with_attempts(&p2).unwrap().1.len(), 3);
        assert_eq!(index.record_with_attempts(&p3).unwrap().1.len(), 1);

        // Clear deletes all day files -> everything disappears cleanly.
        crate::traffic::clear_traffic_dir(dir.path()).unwrap();
        assert!(index.record_with_attempts(&p2).is_none());
        assert!(index.record_with_attempts(&p3).is_none());
    }

    #[test]
    fn older_not_indexed_recomputes_false_after_retention_shrinks() {
        let dir = tempfile::tempdir().unwrap();
        let old_file = dir.path().join("2026-12-17.jsonl");
        let new_file = dir.path().join("2026-12-18.jsonl");

        // 4 older records + MAX_INDEXED newer records -> 4 evicted -> has_older() is true.
        let old_text: String = (0..4).map(|i| rec(i, 0)).collect();
        let new_text: String = (4..MAX_INDEXED + 4).map(|i| rec(i, 0)).collect();
        std::fs::write(&old_file, &old_text).unwrap();
        std::fs::write(&new_file, &new_text).unwrap();

        let mut index = TrafficIndex::new(dir.path().to_path_buf());
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED);
        assert!(index.has_older());

        // Partial trim on the older file leaves 2 unindexed records on disk -> still true.
        let partial_old: String = (2..4).map(|i| rec(i, 0)).collect();
        std::fs::write(&old_file, partial_old).unwrap();
        index.refresh();
        assert!(index.has_older());

        // Retention deletes the older day file -> all remaining records fit inside MAX_INDEXED -> false.
        std::fs::remove_file(&old_file).unwrap();
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED);
        assert!(!index.has_older());

        // Same when a single file grows past MAX_INDEXED and is trimmed from the front below MAX_INDEXED.
        let single_text: String = (0..MAX_INDEXED + 5).map(|i| rec(i, 0)).collect();
        std::fs::write(&new_file, single_text).unwrap();
        index.refresh();
        assert!(index.has_older());

        let trimmed_text: String = (10..MAX_INDEXED + 5).map(|i| rec(i, 0)).collect();
        std::fs::write(&new_file, trimmed_text).unwrap();
        index.refresh();
        assert_eq!(index.len(), MAX_INDEXED - 5);
        assert!(!index.has_older());
    }
}
