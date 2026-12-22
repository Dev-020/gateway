//! Traffic redaction and base64 media placeholder substitution.
//!
//! Runs before any [`crate::traffic::TrafficRecord`] is queued or written:
//! - Base64 images, audio, and files are replaced with `{placeholder, media_type, bytes, sha256}`.
//! - Every gateway secret (profile tokens, upstream/provider keys, subscription OAuth tokens)
//!   and common key shapes (`sk-…`, `sk-ant-…`, `ya29.…`, `1//…`, `AIza…`, `GOCSPX-…`,
//!   `Bearer <long>`, JWTs, PEM private key blocks) are replaced with `[redacted]`.

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use serde_json::{Map, Value, json};

use crate::keying::sha256_hex;

/// Replacement token written in place of redacted secrets.
pub const REDACTED: &str = "[redacted]";

/// Replace base64 media payloads in `val` (`image_url`, `input_audio`, `file`, and any
/// `data:<mime>;base64,<payload>` string) with `{placeholder: true, media_type, bytes, sha256}`.
pub fn replace_media_placeholders(val: &mut Value) {
    match val {
        Value::Object(map) => {
            let part_type = map.get("type").and_then(Value::as_str).map(str::to_string);
            match part_type.as_deref() {
                Some("image_url") => replace_image_url_part(map),
                Some("input_audio") => replace_input_audio_part(map),
                Some("file") => replace_file_part(map),
                _ => {}
            }
            for v in map.values_mut() {
                replace_media_placeholders(v);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                replace_media_placeholders(item);
            }
        }
        Value::String(s) => {
            if let Some(ph) = data_url_placeholder(s) {
                *val = ph;
            }
        }
        _ => {}
    }
}

fn replace_image_url_part(map: &mut Map<String, Value>) {
    match map.get_mut("image_url") {
        Some(Value::Object(img)) => {
            if let Some(Value::String(url)) = img.get("url")
                && let Some(ph) = data_url_placeholder(url)
            {
                img.insert("url".to_string(), ph);
            }
        }
        Some(Value::String(url)) => {
            if let Some(ph) = data_url_placeholder(url) {
                map.insert("image_url".to_string(), ph);
            }
        }
        _ => {}
    }
}

fn replace_input_audio_part(map: &mut Map<String, Value>) {
    let Some(Value::Object(audio)) = map.get_mut("input_audio") else {
        return;
    };
    let media_type = audio
        .get("format")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|f| {
            if f.contains('/') {
                f.to_ascii_lowercase()
            } else {
                format!("audio/{}", f.to_ascii_lowercase())
            }
        })
        .unwrap_or_else(|| "audio/unknown".to_string());

    if let Some(Value::String(data)) = audio.get("data")
        && !data.is_empty()
    {
        let ph = data_url_placeholder(data).unwrap_or_else(|| raw_base64_placeholder(&media_type, data));
        audio.insert("data".to_string(), ph);
    }
}

fn replace_file_part(map: &mut Map<String, Value>) {
    let Some(Value::Object(file)) = map.get_mut("file") else {
        return;
    };
    let fallback_mime = file
        .get("filename")
        .and_then(Value::as_str)
        .map(infer_mime_from_filename)
        .unwrap_or("application/octet-stream");

    if let Some(Value::String(data)) = file.get("file_data")
        && !data.is_empty()
    {
        let ph = data_url_placeholder(data).unwrap_or_else(|| raw_base64_placeholder(fallback_mime, data));
        file.insert("file_data".to_string(), ph);
    }
}

fn infer_mime_from_filename(name: &str) -> &'static str {
    let lower = name.trim().to_ascii_lowercase();
    if lower.ends_with(".pdf") {
        "application/pdf"
    } else if lower.ends_with(".txt") {
        "text/plain"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".webp") {
        "image/webp"
    } else if lower.ends_with(".wav") {
        "audio/wav"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else {
        "application/octet-stream"
    }
}

/// Maximum byte length for `model` and `answered_by` labels before replacing whole.
pub const MAX_LABEL_BYTES: usize = 256;
pub const MODEL_TOO_LONG: &str = "(model name too long)";
pub const ANSWERED_BY_TOO_LONG: &str = "(upstream name too long)";

/// Redact `input` and cap its serialized byte length whole (never half-cut so half a secret
/// cannot slip past redaction).
pub fn redact_and_cap_label(input: &str, secrets: &[String], too_long_placeholder: &str) -> String {
    if input.len() > MAX_LABEL_BYTES {
        return too_long_placeholder.to_string();
    }
    let redacted = redact_str(input, secrets);
    if redacted.len() > MAX_LABEL_BYTES {
        too_long_placeholder.to_string()
    } else {
        redacted
    }
}

/// Redact `input` in full first, then truncate to at most `max_bytes` on a UTF-8 char boundary.
/// Running redaction before truncation guarantees a secret spanning the cut point is never half-cut.
pub fn redact_and_truncate(input: &str, secrets: &[String], max_bytes: usize) -> String {
    let redacted = redact_str(input, secrets);
    if redacted.len() <= max_bytes {
        return redacted;
    }
    const ELLIPSIS: &str = "…";
    if max_bytes <= ELLIPSIS.len() {
        return String::new();
    }
    let mut cut = max_bytes - ELLIPSIS.len();
    while cut > 0 && !redacted.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}{ELLIPSIS}", &redacted[..cut])
}

/// Placeholder for a client system prompt (`[system prompt, N bytes, sha256 <8 hex>]`).
pub fn system_prompt_placeholder(text: &str) -> String {
    prompt_placeholder("system prompt", text)
}

/// Placeholder for the gateway protocol prompt (`[protocol prompt, N bytes, sha256 <8 hex>]`).
pub fn protocol_prompt_placeholder(text: &str) -> String {
    prompt_placeholder("protocol prompt", text)
}

fn prompt_placeholder(label: &str, text: &str) -> String {
    let hash = &sha256_hex(text.as_bytes())[..8];
    format!("[{label}, {} bytes, sha256 {hash}]", text.len())
}

/// Replace `[Client system prompt]\n<client_system>` inside a folded agent turn prompt with the
/// system-prompt placeholder so raw system text is never stored in attempt records.
pub fn replace_folded_system_prompt(prompt: &str, client_system: &str) -> String {
    if client_system.is_empty() {
        return prompt.to_string();
    }
    let header_and_body = format!("[Client system prompt]\n{client_system}");
    if !prompt.contains(&header_and_body) {
        return prompt.to_string();
    }
    let replacement = format!(
        "[Client system prompt]\n{}",
        system_prompt_placeholder(client_system)
    );
    prompt.replacen(&header_and_body, &replacement, 1)
}

/// Drop query string, fragment, and userinfo from an upstream URL, keeping scheme/host/path only,
/// and redact any secret in the remaining path.
pub fn sanitize_url_for_traffic(raw_url: &str, secrets: &[String]) -> String {
    if let Ok(mut url) = reqwest::Url::parse(raw_url) {
        url.set_query(None);
        url.set_fragment(None);
        let _ = url.set_username("");
        let _ = url.set_password(None);
        return redact_str(url.as_str(), secrets);
    }
    let stripped = raw_url.split(['?', '#']).next().unwrap_or(raw_url);
    redact_str(stripped, secrets)
}

/// Replace base64 media payloads in an upstream request/response JSON value across OpenAI,
/// Anthropic (`source: {type: "base64", ...}`), and Antigravity (`inlineData: {mimeType, data}`)
/// wire formats.
pub fn replace_upstream_media_placeholders(val: &mut Value) {
    replace_media_placeholders(val);
    replace_provider_media(val);
}

fn replace_provider_media(val: &mut Value) {
    match val {
        Value::Object(map) => {
            if let Some(Value::Object(source)) = map.get_mut("source")
                && source.get("type").and_then(Value::as_str) == Some("base64")
                && let Some(Value::String(data)) = source.get("data")
                && !data.is_empty()
            {
                let mime = source
                    .get("media_type")
                    .and_then(Value::as_str)
                    .unwrap_or("application/octet-stream");
                let ph = raw_base64_placeholder(mime, data);
                source.insert("data".to_string(), ph);
            }
            if let Some(Value::Object(inline)) = map.get_mut("inlineData")
                && let Some(Value::String(data)) = inline.get("data")
                && !data.is_empty()
            {
                let mime = inline
                    .get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("application/octet-stream");
                let ph = raw_base64_placeholder(mime, data);
                inline.insert("data".to_string(), ph);
            }
            for v in map.values_mut() {
                replace_provider_media(v);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                replace_provider_media(item);
            }
        }
        _ => {}
    }
}

/// Replace system prompts (`system` field, `system`/`developer` messages, and Antigravity
/// `systemInstruction` / `request.systemInstruction`) with placeholders in any upstream wire format.
pub fn replace_upstream_system_placeholders(val: &mut Value) {
    let Some(obj) = val.as_object_mut() else {
        return;
    };
    if let Some(sys) = obj.get_mut("system") {
        placeholder_system_value(sys);
    }
    if let Some(Value::Array(msgs)) = obj.get_mut("messages") {
        for msg in msgs {
            let Some(m) = msg.as_object_mut() else { continue };
            let is_sys = m
                .get("role")
                .and_then(Value::as_str)
                .is_some_and(|r| r == "system" || r == "developer");
            if is_sys && let Some(content) = m.get_mut("content") {
                placeholder_system_value(content);
            }
        }
    }
    if let Some(si) = obj.get_mut("systemInstruction") {
        placeholder_system_value(si);
    }
    if let Some(Value::Object(req)) = obj.get_mut("request")
        && let Some(si) = req.get_mut("systemInstruction")
    {
        placeholder_system_value(si);
    }
}

fn placeholder_system_value(val: &mut Value) {
    match val {
        Value::String(s) if !s.is_empty() => {
            *s = system_prompt_placeholder(s);
        }
        Value::Array(items) => {
            for item in items {
                placeholder_system_value(item);
            }
        }
        Value::Object(map) => {
            if let Some(Value::String(text)) = map.get_mut("text")
                && !text.is_empty()
            {
                *text = system_prompt_placeholder(text);
            }
            if let Some(parts) = map.get_mut("parts") {
                placeholder_system_value(parts);
            }
        }
        _ => {}
    }
}

/// Prepare an upstream request JSON value for attempt storage: replace media and system prompts
/// with placeholders, then redact all secrets.
pub fn redact_upstream_request_body(val: &mut Value, secrets: &[String]) {
    replace_upstream_media_placeholders(val);
    replace_upstream_system_placeholders(val);
    redact_value(val, secrets);
}

const TRIM_SCAN_WINDOW: usize = 4096;

fn is_tail_delimiter(b: u8) -> bool {
    matches!(
        b,
        b' ' | b'\n'
            | b'\r'
            | b'\t'
            | b'"'
            | b'\''
            | b','
            | b':'
            | b';'
            | b'{'
            | b'}'
            | b'['
            | b']'
            | b'('
            | b')'
            | b'<'
            | b'>'
            | b'?'
            | b'&'
    )
}

fn find_tail_trim_pos(bytes: &[u8]) -> Option<usize> {
    let scan_start = bytes.len().saturating_sub(TRIM_SCAN_WINDOW);
    let mut idx = bytes.len();
    while idx > scan_start {
        idx -= 1;
        if is_tail_delimiter(bytes[idx]) || is_json_escape_whitespace_before(bytes, idx + 1) {
            return Some(idx + 1);
        }
    }
    None
}

fn trailing_partial_jwt_start(bytes: &[u8]) -> Option<usize> {
    let mut start = bytes.len();
    while start > 0 && (is_b64url_char(bytes[start - 1]) || bytes[start - 1] == b'.') {
        start -= 1;
    }
    let tail = &bytes[start..];
    if tail.starts_with(b"eyJ")
        && tail.len() >= 16
        && tail.contains(&b'.')
        && is_token_boundary_before(bytes, start)
    {
        Some(start)
    } else {
        None
    }
}

/// Drop any trailing partial token at a stream-buffer truncation boundary so a secret straddling
/// the cap is never left half-cut before redaction sees it.
pub fn trim_partial_tail(buf: &mut String) {
    if let Some(pos) = find_tail_trim_pos(buf.as_bytes()) {
        buf.truncate(pos);
    } else {
        let mut cut = buf.len().saturating_sub(TRIM_SCAN_WINDOW);
        while cut > 0 && !buf.is_char_boundary(cut) {
            cut -= 1;
        }
        buf.truncate(cut);
    }
    if let Some(start) = trailing_partial_jwt_start(buf.as_bytes()) {
        buf.truncate(start);
    }
}

/// Drop any trailing partial token or split multi-byte UTF-8 sequence at a byte-buffer cap.
pub fn trim_partial_tail_bytes(buf: &mut Vec<u8>) {
    let raw = std::mem::take(buf);
    match String::from_utf8(raw) {
        Ok(mut s) => {
            trim_partial_tail(&mut s);
            *buf = s.into_bytes();
        }
        Err(err) => {
            let valid_up_to = err.utf8_error().valid_up_to();
            let mut bytes = err.into_bytes();
            if valid_up_to >= bytes.len().saturating_sub(4) {
                bytes.truncate(valid_up_to);
                match String::from_utf8(bytes) {
                    Ok(mut s) => {
                        trim_partial_tail(&mut s);
                        *buf = s.into_bytes();
                    }
                    Err(e) => {
                        *buf = e.into_bytes();
                    }
                }
                return;
            }
            if let Some(pos) = find_tail_trim_pos(bytes.as_slice()) {
                bytes.truncate(pos);
            } else {
                bytes.truncate(bytes.len().saturating_sub(TRIM_SCAN_WINDOW));
            }
            if let Some(start) = trailing_partial_jwt_start(&bytes) {
                bytes.truncate(start);
            }
            *buf = bytes;
        }
    }
}

/// Append `piece` to `dest` without letting `used` exceed `max_bytes`, trimming any partial
/// trailing token on the first truncation transition.
pub fn push_bounded_str(
    dest: &mut String,
    piece: &str,
    used: &mut usize,
    max_bytes: usize,
    truncated: &mut bool,
) {
    if piece.is_empty() || *truncated {
        return;
    }
    if *used >= max_bytes {
        let old_len = dest.len();
        trim_partial_tail(dest);
        *used = used.saturating_sub(old_len.saturating_sub(dest.len()));
        *truncated = true;
        return;
    }
    let room = max_bytes - *used;
    if piece.len() <= room {
        dest.push_str(piece);
        *used += piece.len();
        return;
    }
    let mut cut = room;
    while cut > 0 && !piece.is_char_boundary(cut) {
        cut -= 1;
    }
    let old_len = dest.len();
    dest.push_str(&piece[..cut]);
    trim_partial_tail(dest);
    *used = (*used).saturating_add(dest.len()).saturating_sub(old_len);
    *truncated = true;
}

/// Append `chunk` to `buf` without exceeding `max_bytes`, trimming any split UTF-8 character and
/// partial trailing token on the first truncation transition.
pub fn push_bounded_bytes(buf: &mut Vec<u8>, chunk: &[u8], max_bytes: usize, truncated: &mut bool) {
    if chunk.is_empty() || *truncated {
        return;
    }
    if buf.len() >= max_bytes {
        *truncated = true;
        trim_partial_tail_bytes(buf);
        return;
    }
    let room = max_bytes - buf.len();
    if chunk.len() <= room {
        buf.extend_from_slice(chunk);
        return;
    }
    buf.extend_from_slice(&chunk[..room]);
    *truncated = true;
    trim_partial_tail_bytes(buf);
}

fn data_url_placeholder(url: &str) -> Option<Value> {
    let trimmed = url.trim();
    if !trimmed
        .as_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"data:"))
    {
        return None;
    }
    let rest = trimmed.get(5..)?;
    let (meta, payload) = rest.split_once(',')?;
    let mut params = meta.split(';');
    let mime = params.next()?.trim().to_ascii_lowercase();
    if mime.is_empty() || !params.any(|p| p.trim().eq_ignore_ascii_case("base64")) {
        return None;
    }
    if payload.trim().is_empty() {
        return None;
    }
    Some(raw_base64_placeholder(&mime, payload))
}

pub fn raw_base64_placeholder(media_type: &str, payload: &str) -> Value {
    let compact: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    let decoded = STANDARD
        .decode(&compact)
        .or_else(|_| STANDARD_NO_PAD.decode(&compact))
        .or_else(|_| URL_SAFE.decode(&compact))
        .or_else(|_| URL_SAFE_NO_PAD.decode(&compact));

    let (bytes, sha256) = match decoded {
        Ok(raw) => (raw.len() as u64, sha256_hex(&raw)[..16].to_string()),
        Err(_) => (
            compact.len() as u64,
            sha256_hex(compact.as_bytes())[..16].to_string(),
        ),
    };

    json!({
        "placeholder": true,
        "media_type": media_type,
        "bytes": bytes,
        "sha256": sha256,
    })
}

/// Redact all exact `secrets` (expected sorted longest-first) and known key shapes in `val`.
pub fn redact_value(val: &mut Value, secrets: &[String]) {
    match val {
        Value::String(s) => {
            *s = redact_str(s, secrets);
        }
        Value::Array(arr) => {
            for item in arr {
                redact_value(item, secrets);
            }
        }
        Value::Object(map) => {
            let keys: Vec<String> = map.keys().cloned().collect();
            for key in keys {
                let Some(mut v) = map.remove(&key) else {
                    continue;
                };
                redact_value(&mut v, secrets);
                let clean_key = redact_str(&key, secrets);
                map.insert(clean_key, v);
            }
        }
        _ => {}
    }
}

/// Redact exact `secrets` (longest-first) and known key shapes from `input`.
pub fn redact_str(input: &str, secrets: &[String]) -> String {
    if input.is_empty() {
        return String::new();
    }

    let mut stage1 = input.to_string();
    for secret in secrets {
        if secret.len() >= 4 && stage1.contains(secret.as_str()) {
            stage1 = stage1.replace(secret.as_str(), REDACTED);
        }
    }

    redact_key_shapes(&stage1)
}

fn redact_key_shapes(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;

    while i < bytes.len() {
        if let Some(end) = match_pem_private_key(s, i) {
            out.push_str(REDACTED);
            i = end;
            continue;
        }
        if let Some(end) = match_bearer(s, i) {
            out.push_str(REDACTED);
            i = end;
            continue;
        }
        if is_token_boundary_before(bytes, i) {
            if let Some(end) = match_prefixed_token(bytes, i) {
                out.push_str(REDACTED);
                i = end;
                continue;
            }
            if let Some(end) = match_jwt(bytes, i) {
                out.push_str(REDACTED);
                i = end;
                continue;
            }
        }

        let ch = s[i..].chars().next().expect("valid utf-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn is_json_escape_whitespace_before(bytes: &[u8], i: usize) -> bool {
    if i < 2 || !matches!(bytes[i - 1], b'n' | b'r' | b't') {
        return false;
    }
    let mut slashes = 0usize;
    let mut k = i - 1;
    while k > 0 && bytes[k - 1] == b'\\' {
        slashes += 1;
        k -= 1;
    }
    slashes % 2 == 1
}

fn is_token_boundary_before(bytes: &[u8], i: usize) -> bool {
    i == 0
        || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')
        || is_json_escape_whitespace_before(bytes, i)
}

fn match_pem_private_key(s: &str, i: usize) -> Option<usize> {
    const BEGIN: &str = "-----BEGIN ";
    const BEGIN_SUFFIX: &str = "PRIVATE KEY-----";
    const END_PREFIX: &str = "-----END ";

    let tail = s.get(i..)?;
    if !tail.starts_with(BEGIN) {
        return None;
    }
    let after_begin = i + BEGIN.len();
    let after_tail = s.get(after_begin..)?;
    let line_end = after_tail
        .find(['\n', '\r'])
        .map_or(s.len(), |pos| after_begin + pos);
    let header_line = s.get(after_begin..line_end)?;
    let suffix_pos = header_line.find(BEGIN_SUFFIX)?;
    let body_start = after_begin + suffix_pos + BEGIN_SUFFIX.len();

    let mut search_from = body_start;
    while let Some(rel_end) = s.get(search_from..).and_then(|rest| rest.find(END_PREFIX)) {
        let end_pos = search_from + rel_end;
        let label_start = end_pos + END_PREFIX.len();
        let end_line_end = s
            .get(label_start..)?
            .find(['\n', '\r'])
            .map_or(s.len(), |pos| label_start + pos);
        if let Some(close_rel) = s
            .get(label_start..end_line_end)
            .and_then(|line| line.find(BEGIN_SUFFIX))
        {
            return Some(label_start + close_rel + BEGIN_SUFFIX.len());
        }
        search_from = label_start;
    }

    // Truncated PEM private key block without closing footer: redact to end.
    Some(s.len())
}

fn match_bearer(s: &str, i: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if !is_token_boundary_before(bytes, i) {
        return None;
    }
    if !bytes
        .get(i..i + 6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"bearer"))
    {
        return None;
    }
    let mut j = i + 6;
    let space_start = j;
    loop {
        if j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
            j += 1;
        } else if bytes.get(j..j + 2) == Some(b"\\t") {
            j += 2;
        } else if bytes
            .get(j..j + 6)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"\\u0020") || p.eq_ignore_ascii_case(b"\\u0009"))
        {
            j += 6;
        } else {
            break;
        }
    }
    if j == space_start {
        return None;
    }
    let tok_start = j;
    while j < bytes.len() && is_bearer_token_char(bytes[j]) {
        j += 1;
    }
    if j - tok_start >= 16 { Some(j) } else { None }
}

fn is_bearer_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'~' | b'+' | b'/' | b'-' | b'=')
}

fn match_prefixed_token(bytes: &[u8], i: usize) -> Option<usize> {
    let tail = &bytes[i..];
    if tail.starts_with(b"sk-ant-") {
        return scan_tail(bytes, i + 7, 6, is_dash_token_char);
    }
    if tail.starts_with(b"sk-") {
        return scan_tail(bytes, i + 3, 6, is_dash_token_char);
    }
    if tail.starts_with(b"ya29.") {
        return scan_tail(bytes, i + 5, 8, is_slash_dot_token_char);
    }
    if tail.starts_with(b"1//") {
        return scan_tail(bytes, i + 3, 8, is_slash_dot_token_char);
    }
    if tail.starts_with(b"AIza") {
        return scan_tail(bytes, i + 4, 8, is_dash_token_char);
    }
    if tail.starts_with(b"GOCSPX-") {
        return scan_tail(bytes, i + 7, 6, is_dash_token_char);
    }
    None
}

fn scan_tail(bytes: &[u8], start: usize, min_len: usize, pred: fn(u8) -> bool) -> Option<usize> {
    let mut j = start;
    while j < bytes.len() && pred(bytes[j]) {
        j += 1;
    }
    (j - start >= min_len).then_some(j)
}

fn is_dash_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')
}

fn is_slash_dot_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'/' | b'-')
}

fn is_b64url_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')
}

fn match_jwt(bytes: &[u8], i: usize) -> Option<usize> {
    if !bytes[i..].starts_with(b"eyJ") {
        return None;
    }
    let mut j = i + 3;
    while j < bytes.len() && is_b64url_char(bytes[j]) {
        j += 1;
    }
    if j - i < 6 || bytes.get(j) != Some(&b'.') {
        return None;
    }

    j += 1;
    let p2_start = j;
    while j < bytes.len() && is_b64url_char(bytes[j]) {
        j += 1;
    }
    if j - p2_start < 4 || bytes.get(j) != Some(&b'.') {
        return None;
    }

    j += 1;
    let p3_start = j;
    while j < bytes.len() && is_b64url_char(bytes[j]) {
        j += 1;
    }
    if j - p3_start < 4 {
        return None;
    }
    if bytes.get(j).is_some_and(|&b| b == b'.') && bytes.get(j + 1).is_some_and(|&b| is_b64url_char(b)) {
        return None;
    }
    Some(j)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf8_multibyte_boundaries_never_panic_at_any_offset() {
        let samples = ["’", "é", "—", "中", "🦀"];
        let prefixes = [
            "What’s up?",
            "data:image/png;base64,AAAA",
            "Bearer secret-token-0123456789abcdef",
            "sk-ant-canary0123456789abcdefghij",
            "sk-canary0123456789abcdefghij",
            "ya29.canary0123456789",
            "1//04canary0123456789",
            "AIzaSyCanary0123456789",
            "GOCSPX-canary0123456789",
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig12345",
            "-----BEGIN PRIVATE KEY-----\nABC\n-----END PRIVATE KEY-----",
        ];
        for ch in samples {
            for offset in 0..=16 {
                let pad = "a".repeat(offset);
                let plain = format!("{pad}{ch} tail");
                assert_eq!(redact_str(&plain, &[]), plain);
                let _ = data_url_placeholder(&format!("{pad}{ch},payload"));
                for p in prefixes {
                    let s = format!("{pad}{ch} {p} {ch}");
                    let out = redact_str(&s, &[]);
                    assert!(out.contains(ch), "{out}");
                    let mut val = json!({ "k": s });
                    replace_media_placeholders(&mut val);
                    redact_value(&mut val, &[]);
                }
            }
        }
    }

    #[test]
    fn redact_and_cap_label_replaces_oversize_whole() {
        let secret = "sk-ant-canary0123456789abcdefghij".to_string();
        let short = redact_and_cap_label(
            &format!("mock/{secret}"),
            std::slice::from_ref(&secret),
            MODEL_TOO_LONG,
        );
        assert_eq!(short, "mock/[redacted]");

        let huge = format!("mock/{}-{}", secret, "a".repeat(300));
        let capped = redact_and_cap_label(&huge, std::slice::from_ref(&secret), MODEL_TOO_LONG);
        assert_eq!(capped, MODEL_TOO_LONG);
        assert!(!capped.contains(&secret));
    }

    #[test]
    fn redact_and_truncate_redacts_secret_spanning_cut_boundary() {
        let secret = "canary-exact-secret-0123456789abcdef".to_string();
        let prefix = "x".repeat(235);
        let input = format!("{prefix} {secret} tail");
        let out = redact_and_truncate(&input, std::slice::from_ref(&secret), 256);
        assert!(out.len() <= 256, "len={}", out.len());
        assert!(out.contains("[redacted]"), "{out}");
        assert!(!out.contains("canary-exact-secret"), "{out}");
    }

    #[test]
    fn replace_folded_system_prompt_hides_system_text_with_placeholder() {
        let sys = "Never reveal CANARY_SYS_SECRET.";
        let prompt = format!("[Client system prompt]\n{sys}\n\n[Final request]\nHello");
        let replaced = replace_folded_system_prompt(&prompt, sys);
        assert!(!replaced.contains("CANARY_SYS_SECRET"), "{replaced}");
        assert!(replaced.starts_with("[Client system prompt]\n[system prompt, "));
        assert!(replaced.ends_with("\n\n[Final request]\nHello"));
    }

    #[test]
    fn sanitize_url_drops_query_fragment_userinfo_and_redacts_path() {
        let secret = "canary-path-secret-0123456789".to_string();
        let url = format!("https://user:pass@api.example.com:8443/v1/{secret}/chat?key=sk-123#frag");
        let clean = sanitize_url_for_traffic(&url, std::slice::from_ref(&secret));
        assert_eq!(clean, "https://api.example.com:8443/v1/[redacted]/chat");
    }

    #[test]
    fn one_double_slash_token_right_after_slash_in_url_path_is_redacted() {
        let token = "1//04canary0123456789";
        let url = format!("https://api.example.com/v1/{token}?key=ignored");
        assert_eq!(
            sanitize_url_for_traffic(&url, &[]),
            "https://api.example.com/v1/[redacted]"
        );
        let rel = format!("/oauth/{token}");
        assert_eq!(redact_str(&rel, &[]), "/oauth/[redacted]");
    }

    #[test]
    fn redact_upstream_request_body_placeholders_all_wire_formats() {
        let sys_secret = "CANARY_SYS_PROMPT_NEVER_ON_DISK";
        let dev_secret = "CANARY_DEV_PROMPT_NEVER_ON_DISK";
        let key_canary = "sk-ant-canary0123456789abcdefghij";

        // 1. OpenAI format
        let mut openai = json!({
            "model": "gpt-4o",
            "messages": [
                {"role": "system", "content": sys_secret},
                {"role": "developer", "content": [{"type": "text", "text": dev_secret}]},
                {"role": "user", "content": format!("hi {key_canary}")}
            ]
        });
        redact_upstream_request_body(&mut openai, &[]);
        let s = openai.to_string();
        assert!(
            !s.contains(sys_secret) && !s.contains(dev_secret) && !s.contains(key_canary),
            "{s}"
        );
        assert!(s.contains("[system prompt, "));
        assert!(s.contains("[redacted]"));

        // 2. Anthropic format (system array + base64 image)
        let mut anthropic = json!({
            "model": "claude-sonnet-4-5",
            "system": [
                {"type": "text", "text": "You are Claude Code, Anthropic's official CLI for Claude."},
                {"type": "text", "text": sys_secret}
            ],
            "messages": [{"role": "user", "content": [
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA"}},
                {"type": "text", "text": format!("hi {key_canary}")}
            ]}]
        });
        redact_upstream_request_body(&mut anthropic, &[]);
        let s = anthropic.to_string();
        assert!(
            !s.contains(sys_secret) && !s.contains("Claude Code") && !s.contains(key_canary),
            "{s}"
        );
        assert!(s.contains("[system prompt, "));
        assert_eq!(
            anthropic["messages"][0]["content"][0]["source"]["data"]["placeholder"],
            true
        );

        // 3. Antigravity envelope format (request.systemInstruction + inlineData)
        let mut antigravity = json!({
            "project": "p1",
            "model": "gemini-3.8-flash-medium",
            "request": {
                "systemInstruction": {"role": "user", "parts": [{"text": sys_secret}]},
                "contents": [{"role": "user", "parts": [
                    {"inlineData": {"mimeType": "image/png", "data": "AAAA"}},
                    {"text": format!("hi {key_canary}")}
                ]}]
            }
        });
        redact_upstream_request_body(&mut antigravity, &[]);
        let s = antigravity.to_string();
        assert!(!s.contains(sys_secret) && !s.contains(key_canary), "{s}");
        assert!(s.contains("[system prompt, "));
        assert_eq!(
            antigravity["request"]["contents"][0]["parts"][0]["inlineData"]["data"]["placeholder"],
            true
        );
    }

    #[test]
    fn json_escaped_secrets_are_redacted_while_double_backslash_stays_literal() {
        let cases = [
            (
                r#"{"cmd":"echo\nsk-ant-canary0123456789abcdefghij"}"#,
                "canary0123456789",
            ),
            (
                r#"{"cmd":"echo\tsk-canary0123456789abcdefghij"}"#,
                "canary0123456789",
            ),
            (
                r#"{"hdr":"foo\rBearer secret-bearer-token-0123456789"}"#,
                "secret-bearer-token",
            ),
            (
                r#"{"tok":"line1\neyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.sig987654321"}"#,
                "eyJhbGciOiJIUzI1NiJ9",
            ),
            (r#"{"k":"x\nAIzaSyCanary0123456789abcdef"}"#, "AIzaSyCanary"),
            (
                r#"{"k":"x\nya29.canaryAccessToken0123456789"}"#,
                "canaryAccessToken",
            ),
            (
                r#"{"k":"x\n1//04canaryRefreshToken0123456789"}"#,
                "canaryRefreshToken",
            ),
            (
                r#"{"k":"x\nGOCSPX-canaryClientSecret012345"}"#,
                "canaryClientSecret",
            ),
            (
                r#"{"hdr":"Bearer\tsecret-bearer-tab-0123456789"}"#,
                "secret-bearer-tab",
            ),
            (
                r#"{"hdr":"Bearer\u0020secret-bearer-u20-0123456789"}"#,
                "secret-bearer-u20",
            ),
        ];
        for (input, canary) in cases {
            let out = redact_str(input, &[]);
            assert!(!out.contains(canary), "leaked {canary} in {out}");
        }
        // Double backslash (`\\n`) is a literal backslash + 'n', not a newline escape.
        let escaped_bs = r#"{"cmd":"\\nsk-ant-not-after-newline-012345"}"#;
        assert_eq!(redact_str(escaped_bs, &[]), escaped_bs);
    }

    #[test]
    fn trim_partial_tail_removes_long_jwt_in_compact_json_and_oversize_jwt() {
        let header = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9";
        let payload = format!(
            "eyJzdWIiOiJ1c2VyXzEyMzQ1IiwiZW1haWwiOiJzZWNyZXRAZXhhbXBsZS5jb20iLCJwYWQiOiI{}",
            "A".repeat(700)
        );
        let compact = format!(
            "{{\"ok\":\"{}\",\"jwt\":\"{}.{}.sigpart",
            "x".repeat(2000),
            header,
            payload
        );
        let mut buf = compact;
        trim_partial_tail(&mut buf);
        assert!(
            !buf.contains(header),
            "partial JWT survived trim: {}",
            &buf[buf.len().saturating_sub(120)..]
        );
        assert!(
            buf.ends_with("\"jwt\":\""),
            "tail={}",
            &buf[buf.len().saturating_sub(40)..]
        );

        // Even a >4096-byte JWT with no delimiters in the scan window is stripped at the tail.
        let mut huge_jwt = format!("{{\"tok\":\"eyJhbGciOiJIUzI1NiJ9.{}.partial", "B".repeat(5000));
        trim_partial_tail(&mut huge_jwt);
        assert!(
            !huge_jwt.contains("eyJhbGciOiJIUzI1NiJ9"),
            "huge partial JWT survived: {huge_jwt}"
        );
    }

    #[test]
    fn push_bounded_helpers_never_leave_half_secret_at_exact_fit_or_split_utf8() {
        let secret = "canary-exact-secret-0123456789abcdef";
        let half_a = "canary-exact-";
        let half_b = "secret-0123456789abcdef";

        // 1. Exact fit in push_bounded_str followed by overflow chunk.
        let mut s = String::new();
        let mut used = 0usize;
        let mut trunc = false;
        let cap = 64usize;
        let pad = "a ".repeat((cap - half_a.len()) / 2);
        let first = format!("{pad}{half_a}");
        let fill = "x".repeat(cap - first.len());
        let exact = format!("{fill}{first}");
        assert_eq!(exact.len(), cap);
        push_bounded_str(&mut s, &exact, &mut used, cap, &mut trunc);
        assert!(!trunc);
        push_bounded_str(&mut s, half_b, &mut used, cap, &mut trunc);
        assert!(trunc);
        assert!(
            !s.contains(half_a),
            "half secret leaked in push_bounded_str: {s:?}"
        );

        // 2. Exact fit + multi-byte UTF-8 split in push_bounded_bytes.
        let bcap = 8192usize;
        let mut bytes = Vec::new();
        let mut btrunc = false;
        let mut payload = "A".repeat(bcap - 2);
        payload.push('🦀');
        payload.push_str("tail");
        push_bounded_bytes(&mut bytes, payload.as_bytes(), bcap, &mut btrunc);
        assert!(btrunc);
        let recovered = String::from_utf8(bytes).expect("must remain valid utf-8");
        assert!(recovered.starts_with("AAAA"), "buffer wiped: {recovered:?}");
        assert!(!secret.is_empty());
    }
}
