//! Shared in-place TOML editing core (`gateway.toml`).
//!
//! Every command that edits `gateway.toml` goes through [`apply`] / [`apply_with_output`]:
//! - Preserves comments, blank lines, key order, CRLF/LF endings, and UTF-8 BOM.
//! - Redacts TOML parse errors (never quotes source lines that could hold a token or key).
//! - Validates the edited text with [`Config::load_from_str`] and any caller check before touching
//!   the file on disk.
//! - Re-reads the file right before replacing it and refuses if it changed since it was read.
//! - Writes one rolling `<config>.bak` copy of the previous text when a write succeeds (never on
//!   a failed command).

use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};

use toml_edit::{Array, DocumentMut, Item, Table, TableLike, Value};

use crate::config::Config;

pub mod agents;
pub mod chains;
pub mod subscriptions;
pub mod upstreams;

const BOM: char = '\u{feff}';

/// `<config path>.bak` (e.g. `gateway.toml` -> `gateway.toml.bak`).
pub fn backup_path(path: &Path) -> PathBuf {
    let mut os: OsString = path.as_os_str().to_os_string();
    os.push(".bak");
    PathBuf::from(os)
}

/// Read the raw text of `path`, mapping missing files to a pointer to `gateway init`.
pub fn read_config_text(path: &Path) -> Result<String, String> {
    match std::fs::read_to_string(path) {
        Ok(t) => Ok(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(format!(
            "no config file at '{}': run `gateway init` first",
            path.display()
        )),
        Err(e) => Err(format!("cannot read '{}': {e}", path.display())),
    }
}

/// Give `edited` the newline style and BOM of `original` (CRLF in, CRLF out; BOM in, BOM out).
pub fn restore_style(original: &str, edited: &str) -> String {
    let mut out = edited.trim_start_matches(BOM).to_string();
    if original.contains("\r\n") {
        out = out.replace("\r\n", "\n").replace('\n', "\r\n");
    }
    if original.starts_with(BOM) {
        out.insert(0, BOM);
    }
    out
}

/// Parse `text` with `toml_edit`, redacting any parse error through `Config::load_from_str`.
pub(crate) fn parse_doc(text: &str) -> Result<DocumentMut, String> {
    match text.parse::<DocumentMut>() {
        Ok(doc) => Ok(doc),
        Err(_) => {
            // The real loader's error is redacted; `toml_edit`'s quotes the offending line.
            match Config::load_from_str(text) {
                Err(e) => Err(e.to_string()),
                Ok(_) => Err("the config file is not valid TOML".to_string()),
            }
        }
    }
}

/// Build a `toml_edit::Value::Array` from string slices.
pub(crate) fn string_array(values: &[String]) -> Value {
    let mut arr = Array::new();
    for v in values {
        arr.push(v.as_str());
    }
    Value::Array(arr)
}

/// Update `key` in `table` to match `desired` while mutating any existing `toml_edit::Array` in
/// place so comments and formatting on untouched elements survive. No-op when already equal.
pub(crate) fn sync_string_array(
    table: &mut dyn TableLike,
    key: &str,
    desired: &[String],
    empty_removes_key: bool,
) -> Result<(), String> {
    let Some(item) = table.get_mut(key) else {
        if !desired.is_empty() {
            table.insert(key, Item::Value(string_array(desired)));
        }
        return Ok(());
    };
    let arr = item
        .as_array_mut()
        .ok_or_else(|| format!("'{key}' is not an array"))?;
    let mut current = Vec::with_capacity(arr.len());
    for v in arr.iter() {
        let s = v
            .as_str()
            .ok_or_else(|| format!("'{key}' must contain strings"))?;
        current.push(s.to_string());
    }
    if current == desired {
        return Ok(());
    }
    if desired.is_empty() && empty_removes_key {
        table.remove(key);
        return Ok(());
    }

    let is_multiline = arr.trailing().as_str().is_some_and(|s| s.contains('\n'))
        || arr.iter().any(|v| {
            v.decor()
                .prefix()
                .and_then(|p| p.as_str())
                .is_some_and(|s| s.contains('\n'))
        });
    let indent = arr
        .iter()
        .find_map(|v| {
            let p = v.decor().prefix().and_then(|p| p.as_str())?;
            let (_, after_nl) = p.rsplit_once('\n')?;
            Some(after_nl.to_string())
        })
        .unwrap_or_else(|| "    ".to_string());

    let mut keep = vec![false; current.len()];
    let mut matched_desired = vec![false; desired.len()];
    let mut cur_idx = 0usize;
    for (d_idx, want) in desired.iter().enumerate() {
        if let Some(rel) = current[cur_idx..].iter().position(|c| c == want) {
            let abs = cur_idx + rel;
            keep[abs] = true;
            matched_desired[d_idx] = true;
            cur_idx = abs + 1;
        }
    }
    for idx in (0..current.len()).rev() {
        if !keep[idx] {
            arr.remove(idx);
        }
    }
    for (d_idx, s) in desired.iter().enumerate() {
        if matched_desired[d_idx] {
            continue;
        }
        if is_multiline {
            let mut v = Value::from(s.as_str());
            v.decor_mut().set_prefix(format!("\n{indent}"));
            arr.insert_formatted(d_idx, v);
        } else {
            arr.insert(d_idx, s.as_str());
        }
    }
    Ok(())
}

/// Insert or replace `key` in `table`, keeping any existing value's inline decor/comments.
pub(crate) fn set_value_preserving_decor(table: &mut dyn TableLike, key: &str, value: impl Into<Value>) {
    let value = value.into();
    match table.get_mut(key).and_then(Item::as_value_mut) {
        Some(existing) => {
            let decor = existing.decor().clone();
            let mut next = value;
            *next.decor_mut() = decor;
            *existing = next;
        }
        None => {
            table.insert(key, Item::Value(value));
        }
    }
}

/// Insert `name = table` under `[<parent_key>]` (creating an implicit `[<parent_key>]` table at
/// the end of the document if missing).
pub(crate) fn insert_subtable(
    doc: &mut DocumentMut,
    parent_key: &str,
    name: &str,
    table: Table,
) -> Result<(), String> {
    let parent = match doc.get_mut(parent_key) {
        Some(item) => item
            .as_table_like_mut()
            .ok_or_else(|| format!("'{parent_key}' in the config is not a table"))?,
        None => {
            let mut t = Table::new();
            t.set_implicit(true);
            doc.insert(parent_key, Item::Table(t));
            doc.get_mut(parent_key)
                .and_then(Item::as_table_like_mut)
                .ok_or_else(|| format!("the config has no [{parent_key}] table"))?
        }
    };
    parent.insert(name, Item::Table(table));
    Ok(())
}

/// Format a key source for `list`/`show`: `env:NAME` and `dotenv:<file>#NAME` as-is, and only the
/// word `"command"` for `!command` sources (never printing a command line or secret).
pub(crate) fn format_key_source_for_display(raw: &str) -> String {
    match crate::keys::KeySource::parse(raw) {
        Ok(crate::keys::KeySource::Command(_)) => "command".to_string(),
        Ok(crate::keys::KeySource::Env(name)) => format!("env:{name}"),
        Ok(crate::keys::KeySource::Dotenv { path, name }) => {
            format!("dotenv:{}#{name}", path.display())
        }
        Err(_) => "<invalid-key-source>".to_string(),
    }
}

/// Validate a `--key` source string without echoing it on error.
pub(crate) fn validate_key_source(raw: &str) -> Result<(), String> {
    crate::keys::KeySource::parse(raw)
        .map(|_| ())
        .map_err(|e| format!("invalid --key: {e}"))
}

/// Ensure a new route name (`[models.*]`, `[chains.*]`, `[subscriptions.*]`) is syntactically
/// valid and does not clash with `[gateway] model_name`, any upstream, chain, subscription, or
/// agent. `self_kind` (`"models"`, `"chains"`, `"subscriptions"`) allows updating an existing
/// entry when `allow_existing` is true.
pub(crate) fn check_route_name(
    cfg: &Config,
    kind: &str,
    name: &str,
    allow_existing: bool,
) -> Result<(), String> {
    if !crate::config::is_valid_route_name(name) {
        return Err(format!(
            "{kind} name '{name}' is not valid: must match [a-z0-9][a-z0-9-]*"
        ));
    }
    if name == cfg.gateway.model_name {
        return Err(format!(
            "name '{name}' clashes with [gateway] model_name '{name}'"
        ));
    }
    if cfg.models.contains_key(name) {
        if kind == "upstream" {
            if !allow_existing {
                return Err(format!("upstream '{name}' already exists"));
            }
        } else {
            return Err(format!("name '{name}' clashes with [models.{name}]"));
        }
    }
    if cfg.chains.contains_key(name) {
        if kind == "chain" {
            if !allow_existing {
                return Err(format!("chain '{name}' already exists"));
            }
        } else {
            return Err(format!("name '{name}' clashes with [chains.{name}]"));
        }
    }
    if cfg.subscriptions.contains_key(name) {
        if kind == "subscription" {
            if !allow_existing {
                return Err(format!("subscription '{name}' already exists"));
            }
        } else {
            return Err(format!("name '{name}' clashes with [subscriptions.{name}]"));
        }
    }
    if cfg.agents.contains_key(name)
        || cfg
            .profiles
            .values()
            .any(|p| p.allowed_agents.iter().any(|a| a == name))
    {
        return Err(format!("name '{name}' clashes with agent '{name}'"));
    }
    Ok(())
}

fn collect_section_comments(t: &Table, out: &mut Vec<(isize, String)>) {
    if !t.is_implicit()
        && let Some(pos) = t.position()
        && let Some(prefix) = t.decor().prefix().and_then(|p| p.as_str())
    {
        let kept = prefix_through_last_blank_line(prefix);
        if !kept.trim().is_empty() {
            out.push((pos, kept.to_string()));
        }
    }
    for (_, item) in t.iter() {
        if let Item::Table(child) = item {
            collect_section_comments(child, out);
        }
    }
}

fn relocate_section_comments(doc: &mut DocumentMut, mut moved: Vec<(isize, String)>) {
    moved.sort_by_key(|(pos, _)| *pos);
    for (pos, kept) in moved.into_iter().rev() {
        let mut best = None;
        min_position_after(doc.as_table(), pos, &mut best);
        let placed = best.is_some_and(|next_pos| prepend_to_table_at(doc.as_table_mut(), next_pos, &kept));
        if !placed {
            let trailing = doc.trailing().as_str().unwrap_or("").to_string();
            let rest = strip_leading_blank_lines(&trailing);
            doc.set_trailing(format!("{kept}{rest}"));
        }
    }
}

/// Remove `name` from `[<parent_key>.*]`, moving any file-level section comments (up to the last
/// blank line above the table or any explicit child subtable) onto the following table or file
/// trailing text so they outlive it.
pub(crate) fn remove_subtable_preserving_comments(
    doc: &mut DocumentMut,
    parent_key: &str,
    name: &str,
) -> Result<(), String> {
    let parent = doc
        .get_mut(parent_key)
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| format!("the config has no [{parent_key}] table"))?;
    if !parent.contains_key(name) {
        return Err(format!("'{name}' not found in [{parent_key}]"));
    }

    let mut moved = Vec::new();
    if let Some(Item::Table(t)) = parent.get(name) {
        collect_section_comments(t, &mut moved);
    }
    parent.remove(name);

    relocate_section_comments(doc, moved);
    Ok(())
}

/// Remove `name` from `[<grand_parent>.<parent_key>.*]` (e.g. `aliases` inside a profile),
/// preserving any file-level section comments above it.
pub(crate) fn remove_child_table_preserving_comments(
    doc: &mut DocumentMut,
    grand_parent: &str,
    parent_key: &str,
    name: &str,
) -> Result<(), String> {
    let parent = doc
        .get_mut(grand_parent)
        .and_then(Item::as_table_like_mut)
        .and_then(|gp| gp.get_mut(parent_key))
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| format!("the config has no [{grand_parent}.{parent_key}] table"))?;
    if !parent.contains_key(name) {
        return Err(format!("'{name}' not found in [{grand_parent}.{parent_key}]"));
    }

    let mut moved = Vec::new();
    if let Some(Item::Table(t)) = parent.get(name) {
        collect_section_comments(t, &mut moved);
    }
    parent.remove(name);

    relocate_section_comments(doc, moved);
    Ok(())
}

/// The part of `prefix` up to and including its last blank line ("" if it has none).
fn prefix_through_last_blank_line(prefix: &str) -> &str {
    let mut end = 0;
    let mut offset = 0;
    for line in prefix.split_inclusive('\n') {
        offset += line.len();
        if line.trim().is_empty() {
            end = offset;
        }
    }
    &prefix[..end]
}

fn strip_leading_blank_lines(text: &str) -> &str {
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        if !line.trim().is_empty() {
            break;
        }
        offset += line.len();
    }
    &text[offset..]
}

/// The smallest header position above `after` among the explicit tables under `t`.
fn min_position_after(t: &Table, after: isize, best: &mut Option<isize>) {
    for (_, item) in t.iter() {
        if let Item::Table(child) = item {
            if !child.is_implicit()
                && let Some(pos) = child.position()
                && pos > after
                && best.is_none_or(|b| pos < b)
            {
                *best = Some(pos);
            }
            min_position_after(child, after, best);
        }
    }
}

/// Put `kept` above the header of the table at `pos`. Returns whether that table was found.
fn prepend_to_table_at(t: &mut Table, pos: isize, kept: &str) -> bool {
    for (_, item) in t.iter_mut() {
        if let Item::Table(child) = item {
            if !child.is_implicit() && child.position() == Some(pos) {
                let old = child.decor().prefix().and_then(|p| p.as_str()).unwrap_or("");
                let new = format!("{kept}{}", strip_leading_blank_lines(old));
                child.decor_mut().set_prefix(new);
                return true;
            }
            if prepend_to_table_at(child, pos, kept) {
                return true;
            }
        }
    }
    false
}

fn write_temp_synced(path: &Path, content: &str) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    file.write_all(content.as_bytes())?;
    file.flush()?;
    file.sync_all()?;
    Ok(())
}

/// Check the edited text with the real loader (and `extra`). If both `original` and `new_text`
/// parse as `toml::Table` (ignoring a leading UTF-8 BOM) and are equal, return `Ok(false)` without
/// touching disk. Otherwise verify `path` still matches `original`, replace `path` atomically, and
/// write `<path>.bak` holding `original`, returning `Ok(true)`.
///
/// On any refusal or write error, leaves `path` untouched, writes no `.bak`, and removes any temp
/// files.
pub fn write_checked(
    path: &Path,
    original: &str,
    new_text: &str,
    extra: &dyn Fn(&Config) -> Result<(), String>,
) -> Result<bool, String> {
    let cfg = Config::load_from_str(new_text).map_err(|e| format!("the change was refused: {e}"))?;
    extra(&cfg).map_err(|e| format!("the change was refused: {e}"))?;

    if let (Ok(old_tbl), Ok(new_tbl)) = (
        toml::from_str::<toml::Table>(original.trim_start_matches(BOM)),
        toml::from_str::<toml::Table>(new_text.trim_start_matches(BOM)),
    ) && old_tbl == new_tbl
    {
        return Ok(false);
    }

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let suffix: [u8; 8] = rand::random();
    let suffix_hex: String = suffix.iter().map(|b| format!("{b:02x}")).collect();
    let temp = parent.join(format!(".gateway_edit_{suffix_hex}.tmp"));
    let temp_bak = parent.join(format!(".gateway_bak_{suffix_hex}.tmp"));

    let cleanup = || {
        let _ = std::fs::remove_file(&temp);
        let _ = std::fs::remove_file(&temp_bak);
    };

    if let Err(e) = write_temp_synced(&temp, new_text) {
        cleanup();
        return Err(format!("cannot write '{}': {e}", path.display()));
    }
    if let Err(e) = write_temp_synced(&temp_bak, original) {
        cleanup();
        return Err(format!("cannot write backup for '{}': {e}", path.display()));
    }

    match std::fs::read_to_string(path) {
        Ok(current) if current == original => {}
        Ok(_) => {
            cleanup();
            return Err("the change was refused: the config changed, run the command again".to_string());
        }
        Err(e) => {
            cleanup();
            return Err(format!("cannot read '{}': {e}", path.display()));
        }
    }

    let bak = backup_path(path);
    let prev_bak = std::fs::read(&bak).ok();
    if let Err(e) = std::fs::rename(&temp_bak, &bak) {
        cleanup();
        return Err(format!("cannot write backup '{}': {e}", bak.display()));
    }

    if let Err(e) = std::fs::rename(&temp, path) {
        let _ = std::fs::remove_file(&temp);
        match prev_bak {
            Some(bytes) => {
                let _ = std::fs::write(&bak, bytes);
            }
            None => {
                let _ = std::fs::remove_file(&bak);
            }
        }
        return Err(format!("cannot write '{}': {e}", path.display()));
    }

    Ok(true)
}

/// Read the file, run `edit` over its text, check, and atomically write the result and backup if
/// the parsed TOML changed. Returns `Ok(true)` if written, `Ok(false)` if nothing changed.
pub fn apply(
    path: &Path,
    edit: impl FnOnce(&str) -> Result<String, String>,
    extra: &dyn Fn(&Config) -> Result<(), String>,
) -> Result<bool, String> {
    apply_with_output(path, |text| edit(text).map(|edited| (edited, ())), extra).map(|opt| opt.is_some())
}

/// Like [`apply`], returning `Ok(Some(out))` only if the write succeeds, or `Ok(None)` if the
/// parsed TOML was unchanged and nothing was written.
pub fn apply_with_output<T>(
    path: &Path,
    edit: impl FnOnce(&str) -> Result<(String, T), String>,
    extra: &dyn Fn(&Config) -> Result<(), String>,
) -> Result<Option<T>, String> {
    let original = read_config_text(path)?;
    let (edited, out) = edit(&original)?;
    let new_text = restore_style(&original, &edited);
    if write_checked(path, &original, &new_text, extra)? {
        Ok(Some(out))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str =
        "[profiles.one]\ntoken = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"\n";
    const VALID_TWO: &str = "[profiles.one]\ntoken = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"\ntool_policy = \"read-only\"\n";

    #[test]
    fn changed_under_us_is_refused_and_writes_no_backup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gateway.toml");
        std::fs::write(&path, VALID).unwrap();

        let err = apply(
            &path,
            |_| {
                // Simulate another writer modifying the file after initial read.
                std::fs::write(&path, VALID_TWO).unwrap();
                Ok(format!(
                    "{VALID}[profiles.two]\ntoken = \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n"
                ))
            },
            &|_| Ok(()),
        )
        .unwrap_err();

        assert!(err.contains("the config changed, run the command again"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), VALID_TWO);
        assert!(!backup_path(&path).exists(), "failed write must leave no .bak");
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["gateway.toml".to_string()]);
    }

    #[test]
    fn backup_holds_exact_previous_text_and_rolls_on_success() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gateway.toml");
        let v1 = format!("\u{feff}{}", VALID.replace('\n', "\r\n"));
        std::fs::write(&path, &v1).unwrap();

        apply(
            &path,
            |text| {
                Ok(text.replace(
                    "[profiles.one]\r\n",
                    "[profiles.one]\r\ntool_policy = \"read-only\"\r\n",
                ))
            },
            &|_| Ok(()),
        )
        .unwrap();

        let bak = backup_path(&path);
        assert_eq!(std::fs::read_to_string(&bak).unwrap(), v1);
        let v2 = std::fs::read_to_string(&path).unwrap();
        assert_ne!(v2, v1);

        // A refused edit leaves the existing .bak unchanged.
        let err = apply(&path, |_| Ok("not valid toml = [".to_string()), &|_| Ok(())).unwrap_err();
        assert!(err.contains("refused"), "{err}");
        assert_eq!(std::fs::read_to_string(&bak).unwrap(), v1);

        // A second valid edit rolls .bak to v2.
        apply(&path, |text| Ok(text.replace("read-only", "all")), &|_| Ok(())).unwrap();
        assert_eq!(std::fs::read_to_string(&bak).unwrap(), v2);
    }

    #[test]
    fn failed_backup_leaves_config_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gateway.toml");
        std::fs::write(&path, VALID).unwrap();
        // Put a directory at `<config>.bak` so writing the backup fails.
        std::fs::create_dir(backup_path(&path)).unwrap();

        let err = apply(&path, |_| Ok(VALID_TWO.to_string()), &|_| Ok(())).unwrap_err();
        assert!(err.contains("cannot write backup"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), VALID);
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 2, "no temp files should remain: {names:?}");
    }

    #[test]
    fn equal_toml_values_skip_write_and_backup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gateway.toml");
        let original = "[profiles.one]\ntoken = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'\ntool_policy = 'read-only'\n";
        std::fs::write(&path, original).unwrap();

        let quote_changed = "[profiles.one]\ntoken = \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"\ntool_policy = \"read-only\"\r\n";
        let wrote = apply(&path, |_| Ok(quote_changed.to_string()), &|_| Ok(())).unwrap();
        assert!(!wrote, "quote and newline differences must not write");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        assert!(!backup_path(&path).exists());

        // Validation / extra check still runs before the equality check.
        let err = apply(&path, |_| Ok(quote_changed.to_string()), &|_| {
            Err("blocked by extra check".to_string())
        })
        .unwrap_err();
        assert!(err.contains("blocked by extra check"), "{err}");
    }
}
