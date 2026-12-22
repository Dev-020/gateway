//! Tool call ids as they are sent to a provider (#041).
//!
//! A client keeps the ids it was given and sends them back after a model switch. The Antigravity
//! subscription's ids carry a thought signature (tens of thousands of characters, with `~`), which
//! other providers refuse. Only what is sent out changes: the client keeps its ids, and the
//! Antigravity translator, which needs the signature back, does not use this.

use std::borrow::Cow;

use crate::keying::sha256_hex;

/// The longest id sent as it is.
pub const MAX_TOOL_ID_LEN: usize = 40;

/// `id` itself when it matches `^[a-zA-Z0-9_-]{1,40}$`, else `call_` and 32 hex characters of the
/// SHA-256 of the whole id. It keeps no state, so a call and its result map alike on every turn and
/// after a restart, and distinct ids stay distinct.
pub fn outbound_tool_id(id: &str) -> Cow<'_, str> {
    let safe = (1..=MAX_TOOL_ID_LEN).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if safe {
        Cow::Borrowed(id)
    } else {
        Cow::Owned(format!("call_{}", &sha256_hex(id.as_bytes())[..32]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_safe_ids_and_replaces_the_others_deterministically() {
        let longest = "a".repeat(MAX_TOOL_ID_LEN);
        for id in [
            "call_1",
            "toolu_01A09q90qw90lq917835lq9",
            "a-b_C9",
            longest.as_str(),
        ] {
            assert_eq!(outbound_tool_id(id), id);
        }
        let too_long = "a".repeat(MAX_TOOL_ID_LEN + 1);
        let signed = format!("call_1~{}", "s+/=".repeat(10_000));
        let mut seen = Vec::new();
        for id in [
            too_long.as_str(),
            signed.as_str(),
            "call_1~x",
            "call_1~y",
            "a.b:0",
            "é",
            "",
        ] {
            let out = outbound_tool_id(id).into_owned();
            assert_eq!(out.len(), 37, "{out}");
            assert_eq!(outbound_tool_id(&out), out, "the result is itself safe");
            assert_eq!(outbound_tool_id(id), out);
            assert!(!seen.contains(&out), "{out}");
            seen.push(out);
        }
        // Pinned: the mapping must not change between versions, or a turn's ids would.
        assert_eq!(
            outbound_tool_id("a.b:0"),
            format!("call_{}", &sha256_hex(b"a.b:0")[..32])
        );
    }
}
