//! The `Secret` type: wraps a sensitive token or key so it cannot be leaked.
//!
//! Invariant: `Debug` and `Display` print `<redacted>`, never the inner value.
//! Constant-time comparison is supported via `subtle::ConstantTimeEq`.

use std::fmt;
use std::sync::{Arc, RwLock};
use subtle::ConstantTimeEq;

/// Minimum byte length for an exact-match secret to be added to [`SecretVault`]
/// (avoids matching short common words if a test uses a trivial dummy value).
const MIN_VAULT_SECRET_LEN: usize = 4;

/// Thread-safe registry of exact secret strings held or resolved by the gateway.
///
/// Used by traffic redaction so every profile token, upstream key, provider key, and
/// subscription access/refresh token is scrubbed before any record is queued or written.
/// `Debug` prints `<redacted>`.
#[derive(Clone, Default)]
pub struct SecretVault {
    inner: Arc<RwLock<Vec<String>>>,
}

impl SecretVault {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a secret value if it is non-empty and at least `MIN_VAULT_SECRET_LEN` bytes.
    /// Kept deduplicated and sorted longest-first so longer tokens redact before substrings.
    pub fn insert(&self, raw: &str) {
        if raw.len() < MIN_VAULT_SECRET_LEN {
            return;
        }
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if guard.iter().any(|s| s == raw) {
            return;
        }
        guard.push(raw.to_string());
        guard.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    }

    /// Snapshot all known secrets (longest first).
    pub fn snapshot(&self) -> Vec<String> {
        self.inner.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl fmt::Debug for SecretVault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecretVault(<redacted>)")
    }
}

/// Wraps a secret string (e.g. an API token or key).
#[derive(Clone, Default)]
pub struct Secret(String);

impl PartialEq for Secret {
    fn eq(&self, other: &Self) -> bool {
        self.constant_time_eq(other.expose_secret())
    }
}

impl Eq for Secret {}

impl Secret {
    /// Create a new secret from any string-like value.
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }

    /// Expose the underlying secret as a string slice.
    ///
    /// Use only where the raw secret is intentionally required (e.g. `token --show`
    /// or passing an auth header upstream).
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Expose the secret as raw bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// Return the byte length of the secret.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Return true if the secret is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Compare this secret against a candidate string in constant time.
    ///
    /// Even if lengths differ, a dummy comparison is performed so timing
    /// does not leak length information.
    pub fn constant_time_eq(&self, candidate: &str) -> bool {
        let a = self.as_bytes();
        let b = candidate.as_bytes();
        if a.len() == b.len() {
            a.ct_eq(b).into()
        } else {
            let _ = a.ct_eq(a);
            false
        }
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<redacted>")
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<redacted>")
    }
}

impl serde::Serialize for Secret {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for Secret {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Ok(Secret(s))
    }
}

impl ConstantTimeEq for Secret {
    fn ct_eq(&self, other: &Self) -> subtle::Choice {
        let a = self.as_bytes();
        let b = other.as_bytes();
        if a.len() == b.len() {
            a.ct_eq(b)
        } else {
            let _ = a.ct_eq(a);
            subtle::Choice::from(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_and_display_contain_no_token() {
        let raw = "super-secret-token-1234567890abcdef";
        let secret = Secret::new(raw);
        let debug = format!("{:?}", secret);
        let display = format!("{}", secret);

        assert_eq!(debug, "<redacted>");
        assert_eq!(display, "<redacted>");
        assert!(!debug.contains(raw));
        assert!(!display.contains(raw));
    }

    #[test]
    fn constant_time_comparison() {
        let secret = Secret::new("0123456789abcdef0123456789abcdef");
        assert!(secret.constant_time_eq("0123456789abcdef0123456789abcdef"));
        assert!(!secret.constant_time_eq("0123456789abcdef0123456789abcdeg"));
        assert!(!secret.constant_time_eq("short"));
    }
}
