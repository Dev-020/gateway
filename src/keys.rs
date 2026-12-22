//! Key sources and the resolver that runs them (Decision 9; P5 decision 2).
//!
//! A key source is `!<command>`, `env:<NAME>` or `dotenv:<path>#<NAME>`. Keys are resolved at call
//! time. Errors name the source kind and NAME only, never a value or a file's contents.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

use crate::secret::{Secret, SecretVault};

#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    #[error("key command timed out after 30 seconds")]
    Timeout,
    #[error("key command failed with exit code {0:?}")]
    CommandFailed(Option<i32>),
    #[error("key command returned empty output")]
    EmptyOutput,
    #[error("key command I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("key command not found: {0}")]
    CommandNotFound(String),
    /// An `env:` or `dotenv:` source. It names the source kind and NAME only, never a value.
    #[error("key source {kind} '{name}': {reason}")]
    Source {
        kind: &'static str,
        name: String,
        reason: &'static str,
    },
}

/// A key source string that is not one of the accepted forms. The message never echoes the
/// string, since a literal key pasted into the config would otherwise be printed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeySourceParseError {
    #[error(
        "a key source must be '!<command>', 'env:<NAME>' or 'dotenv:<path>#<NAME>' (a literal key is refused)"
    )]
    UnknownForm,
    #[error("the '!' key source needs a command")]
    EmptyCommand,
    #[error("the 'env:' key source needs a variable name")]
    EmptyEnvName,
    #[error("the 'dotenv:' key source must look like 'dotenv:<path>#<NAME>'")]
    BadDotenv,
}

/// Where a provider key comes from. Resolved at call time, on every request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySource {
    /// `!<command>`: run under the [`KeyResolver`] rules.
    Command(String),
    /// `env:<NAME>`: the gateway process's environment variable.
    Env(String),
    /// `dotenv:<path>#<NAME>`: a `NAME=value` line of a dotenv file, read when asked.
    Dotenv { path: PathBuf, name: String },
}

impl KeySource {
    /// Parse one key source string.
    pub fn parse(s: &str) -> Result<Self, KeySourceParseError> {
        if let Some(cmd) = s.strip_prefix('!') {
            let cmd = cmd.trim();
            if cmd.is_empty() {
                return Err(KeySourceParseError::EmptyCommand);
            }
            return Ok(Self::Command(cmd.to_string()));
        }
        if let Some(name) = s.strip_prefix("env:") {
            let name = name.trim();
            if name.is_empty() {
                return Err(KeySourceParseError::EmptyEnvName);
            }
            return Ok(Self::Env(name.to_string()));
        }
        if let Some(rest) = s.strip_prefix("dotenv:") {
            let Some((path, name)) = rest.rsplit_once('#') else {
                return Err(KeySourceParseError::BadDotenv);
            };
            let (path, name) = (path.trim(), name.trim());
            if path.is_empty() || name.is_empty() {
                return Err(KeySourceParseError::BadDotenv);
            }
            return Ok(Self::Dotenv {
                path: PathBuf::from(path),
                name: name.to_string(),
            });
        }
        Err(KeySourceParseError::UnknownForm)
    }

    /// `command`, `env` or `dotenv`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Command(_) => "command",
            Self::Env(_) => "env",
            Self::Dotenv { .. } => "dotenv",
        }
    }
}

/// The value of `name` in dotenv text: `NAME=value` lines with an optional `export `, surrounding
/// quotes stripped, `#` comment and blank lines skipped, the first match winning.
fn dotenv_lookup(text: &str, name: &str) -> Option<String> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = match line.strip_prefix("export") {
            Some(rest) if rest.starts_with(char::is_whitespace) => rest.trim_start(),
            _ => line,
        };
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() != name {
            continue;
        }
        let value = value.trim();
        let unquoted = ['"', '\'']
            .iter()
            .find_map(|q| value.strip_prefix(*q).and_then(|v| v.strip_suffix(*q)))
            .unwrap_or(value);
        return Some(unquoted.to_string());
    }
    None
}

fn source_error(kind: &'static str, name: &str, reason: &'static str) -> KeyError {
    KeyError::Source {
        kind,
        name: name.to_string(),
        reason,
    }
}

/// Resolve an `env:` source through `lookup` (the process environment, or a test's map).
fn resolve_env(name: &str, lookup: impl Fn(&str) -> Option<std::ffi::OsString>) -> Result<Secret, KeyError> {
    let Some(raw) = lookup(name) else {
        return Err(source_error("env", name, "variable is not set"));
    };
    let Ok(value) = raw.into_string() else {
        return Err(source_error("env", name, "value is not valid unicode"));
    };
    let value = value.trim();
    if value.is_empty() {
        return Err(source_error("env", name, "value is empty"));
    }
    Ok(Secret::new(value))
}

/// Resolve a `dotenv:` source: read the file now and look the name up.
async fn resolve_dotenv(path: &Path, name: &str) -> Result<Secret, KeyError> {
    let Ok(bytes) = tokio::fs::read(path).await else {
        return Err(source_error("dotenv", name, "file cannot be read"));
    };
    let text = String::from_utf8_lossy(&bytes);
    match dotenv_lookup(&text, name) {
        None => Err(source_error("dotenv", name, "name not found in the file")),
        Some(v) if v.is_empty() => Err(source_error("dotenv", name, "value is empty")),
        Some(v) => Ok(Secret::new(v)),
    }
}

/// Resolves dynamic provider API keys by executing a configured command under a mutex.
#[derive(Debug, Clone, Default)]
pub struct KeyResolver {
    lock: Arc<Mutex<()>>,
    secret_vault: Arc<std::sync::Mutex<Option<SecretVault>>>,
}

impl KeyResolver {
    pub fn new() -> Self {
        Self {
            lock: Arc::new(Mutex::new(())),
            secret_vault: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Attach a [`SecretVault`] so every resolved key is recorded for traffic redaction.
    pub fn attach_secret_vault(&self, vault: SecretVault) {
        *self.secret_vault.lock().unwrap_or_else(|e| e.into_inner()) = Some(vault);
    }

    fn record_secret(&self, secret: &Secret) {
        if let Some(vault) = self
            .secret_vault
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            vault.insert(secret.expose_secret());
        }
    }

    /// Best-effort synchronous lookup for `env:` and `dotenv:` sources (never runs `!command`).
    pub fn try_resolve_static(source: &KeySource) -> Option<Secret> {
        match source {
            KeySource::Command(_) => None,
            KeySource::Env(name) => resolve_env(name, |n| std::env::var_os(n)).ok(),
            KeySource::Dotenv { path, name } => {
                let bytes = std::fs::read(path).ok()?;
                let text = String::from_utf8_lossy(&bytes);
                let val = dotenv_lookup(&text, name)?;
                if val.is_empty() {
                    None
                } else {
                    Some(Secret::new(val))
                }
            }
        }
    }

    /// Resolve any key source. Only commands take the mutex.
    pub async fn resolve_source(&self, source: &KeySource) -> Result<Secret, KeyError> {
        let secret = match source {
            KeySource::Command(cmd) => self.resolve(cmd).await?,
            KeySource::Env(name) => resolve_env(name, |n| std::env::var_os(n))?,
            KeySource::Dotenv { path, name } => resolve_dotenv(path, name).await?,
        };
        self.record_secret(&secret);
        Ok(secret)
    }

    pub async fn resolve(&self, command: &str) -> Result<Secret, KeyError> {
        let _guard = self.lock.lock().await;

        let (exe, args) =
            crate::process::resolve_command(command).map_err(|e| KeyError::CommandNotFound(e.to_string()))?;

        let mut cmd = tokio::process::Command::new(exe);
        cmd.args(&args);
        cmd.kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
        cmd.env_clear();
        for key in crate::process::ENV_ALLOWLIST {
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::piped());

        let output = tokio::time::timeout(Duration::from_secs(30), cmd.output())
            .await
            .map_err(|_| KeyError::Timeout)?
            .map_err(KeyError::Io)?;

        if !output.status.success() {
            return Err(KeyError::CommandFailed(output.status.code()));
        }

        let key_str = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if key_str.is_empty() {
            return Err(KeyError::EmptyOutput);
        }
        Ok(Secret::new(key_str))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CANARY: &str = "sk-canary-KEYVALUE-0123456789";

    #[test]
    fn parse_accepts_the_three_forms() {
        assert_eq!(
            KeySource::parse("!node get.js").unwrap(),
            KeySource::Command("node get.js".into())
        );
        assert_eq!(
            KeySource::parse("env:MY_KEY").unwrap(),
            KeySource::Env("MY_KEY".into())
        );
        assert_eq!(
            KeySource::parse("dotenv:C:/a b/.env#MISTRAL_0").unwrap(),
            KeySource::Dotenv {
                path: PathBuf::from("C:/a b/.env"),
                name: "MISTRAL_0".into()
            }
        );
    }

    #[test]
    fn parse_refuses_a_literal_key_without_echoing_it() {
        let err = KeySource::parse(CANARY).unwrap_err();
        assert_eq!(err, KeySourceParseError::UnknownForm);
        assert!(!err.to_string().contains(CANARY));
        assert!(!format!("{err:?}").contains(CANARY));
        for bad in [
            "!",
            "!  ",
            "env:",
            "dotenv:",
            "dotenv:x",
            "dotenv:#N",
            "dotenv:p#",
            "",
        ] {
            assert!(KeySource::parse(bad).is_err(), "{bad:?} must be refused");
        }
    }

    #[test]
    fn dotenv_handles_quotes_export_comments_and_first_match() {
        let text =
            "\u{feff}# comment\n\nexport A=\"quoted\"\nB='single'\n  C = spaced \nA=second\nD=\nEXPORTED=1\n";
        assert_eq!(dotenv_lookup(text, "A").as_deref(), Some("quoted"));
        assert_eq!(dotenv_lookup(text, "B").as_deref(), Some("single"));
        assert_eq!(dotenv_lookup(text, "C").as_deref(), Some("spaced"));
        assert_eq!(dotenv_lookup(text, "D").as_deref(), Some(""));
        assert_eq!(dotenv_lookup(text, "MISSING"), None);
        assert_eq!(dotenv_lookup(text, "XPORTED"), None);
    }

    #[test]
    fn env_source_errors_name_kind_and_name_only() {
        let ok = resolve_env("K", |_| Some(CANARY.into())).unwrap();
        assert_eq!(ok.expose_secret(), CANARY);
        let missing = resolve_env("K", |_| None).unwrap_err();
        assert_eq!(missing.to_string(), "key source env 'K': variable is not set");
        let empty = resolve_env("K", |_| Some("  ".into())).unwrap_err();
        assert_eq!(empty.to_string(), "key source env 'K': value is empty");
        assert!(!format!("{ok:?}").contains(CANARY));
    }

    #[tokio::test]
    async fn dotenv_source_reads_at_call_time_and_hides_values() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(".env");
        std::fs::write(&file, format!("K1={CANARY}\nK2=\n")).unwrap();
        let resolver = KeyResolver::new();
        let src = |name: &str| KeySource::Dotenv {
            path: file.clone(),
            name: name.into(),
        };
        let got = resolver.resolve_source(&src("K1")).await.unwrap();
        assert_eq!(got.expose_secret(), CANARY);
        // edited without a restart
        std::fs::write(&file, "K1=changed\n").unwrap();
        let got = resolver.resolve_source(&src("K1")).await.unwrap();
        assert_eq!(got.expose_secret(), "changed");

        std::fs::write(&file, format!("K1={CANARY}\nK2=\n")).unwrap();
        for (name, reason) in [("K2", "value is empty"), ("NOPE", "name not found in the file")] {
            let e = resolver.resolve_source(&src(name)).await.unwrap_err();
            assert_eq!(e.to_string(), format!("key source dotenv '{name}': {reason}"));
            assert!(!e.to_string().contains(CANARY) && !format!("{e:?}").contains(CANARY));
        }
        let gone = KeySource::Dotenv {
            path: dir.path().join("missing.env"),
            name: "K1".into(),
        };
        let e = resolver.resolve_source(&gone).await.unwrap_err();
        assert_eq!(e.to_string(), "key source dotenv 'K1': file cannot be read");
        assert!(!e.to_string().contains("missing.env"));
    }
}
