//! The monitoring dashboard's server side (#033 S2, #039): its own token, the access rules,
//! live-state snapshots and the JSON APIs under `/dashboard/api/`, including the rate-limited
//! `POST /dashboard/api/usage/refresh` action.
//!
//! - It exists only with `[dashboard] enabled = true` on a loopback `[server] bind`. Otherwise no
//!   route is added and no token file is made.
//! - The token lives in `<data-dir>/dashboard/token`, in a folder restricted to the current user.
//!   If that cannot be done the dashboard stays off, with one warning.
//! - The token is separate from the profile tokens: neither opens the other's routes.
//! - A browser gets it in the URL **fragment** (see [`browser_url`]), which is never sent to a
//!   server, so it is in no request line and no log.

pub mod access;
pub mod api;
pub mod index;
pub mod live;
pub mod page;
pub mod refresh;

use std::collections::HashSet;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use crate::config::{Config, SubscriptionKind, is_loopback, new_token};
use crate::outcome::format_rfc3339_ms;
use crate::secret::{Secret, SecretVault};
use crate::subscriptions::oauth::{
    BrowserOpener, FolderAccess, SystemFolderAccess, TokenStore, rename_with_retry,
};

use index::TrafficIndex;
use live::{LiveAttempts, LiveRequests};
use refresh::RefreshGate;

/// The folder under the data folder that holds the token.
const TOKEN_DIR: &str = "dashboard";
const TOKEN_FILE: &str = "token";

/// Where the dashboard token is kept.
pub fn token_path(data_dir: &Path) -> PathBuf {
    data_dir.join(TOKEN_DIR).join(TOKEN_FILE)
}

/// The address that opens the dashboard signed in. The token is in the fragment: a browser keeps
/// it to itself, so the page reads it from `location.hash` and sends it as a header.
pub fn browser_url(host: &str, port: u16, token: &Secret) -> String {
    format!("http://{host}:{port}/dashboard#token={}", token.expose_secret())
}

/// A token is 32 random bytes as 64 lower-case hex characters.
fn is_token(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The stored token, without creating or changing anything (`None` when there is none).
pub fn read_token(data_dir: &Path) -> Option<Secret> {
    let path = token_path(data_dir);
    if !std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_file()) {
        return None;
    }
    let text = std::fs::read_to_string(&path).ok()?;
    let token = text.trim();
    is_token(token).then(|| Secret::new(token))
}

/// The stored token, or a new one. The folder is restricted to the current user **before** anything
/// is read from or written into it. `taken` are tokens it must differ from (the profiles').
pub fn load_or_create_token(
    data_dir: &Path,
    access: &dyn FolderAccess,
    taken: &HashSet<String>,
) -> Result<Secret, String> {
    let dir = data_dir.join(TOKEN_DIR);
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create '{}': {e}", dir.display()))?;
    access.restrict_dir(&dir)?;

    let path = token_path(data_dir);
    if let Some(token) = read_token(data_dir)
        && !taken.contains(token.expose_secret())
    {
        access.restrict_file(&path)?;
        return Ok(token);
    }

    let token = new_token(taken);
    let tmp = dir.join(format!(
        ".token_{}_{:016x}.tmp",
        std::process::id(),
        rand::random::<u64>()
    ));
    let written = (|| -> io::Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        f.write_all(token.as_bytes())?;
        f.flush()
    })()
    .map_err(|e| format!("cannot write '{}': {e}", tmp.display()))
    .and_then(|()| access.restrict_file(&tmp))
    .and_then(|()| {
        rename_with_retry(&tmp, &path).map_err(|e| format!("cannot write '{}': {e}", path.display()))
    });
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(Secret::new(token))
}

/// One configured subscription, with the store its cached state is read from.
struct SubscriptionView {
    name: String,
    kind: SubscriptionKind,
    store: TokenStore,
}

/// Everything the dashboard holds while it is on.
pub struct Dashboard {
    token: Secret,
    bind: String,
    port: u16,
    started: Instant,
    /// When the configuration was loaded (RFC 3339): the gateway does not reload it.
    loaded_at: String,
    data_dir: PathBuf,
    /// Requests in flight and recent failures.
    pub live: Arc<LiveRequests>,
    /// Upstream attempts currently running.
    pub live_attempts: Arc<LiveAttempts>,
    traffic_index: Arc<Mutex<TrafficIndex>>,
    subscriptions: Vec<SubscriptionView>,
    refresh: Arc<RefreshGate>,
}

impl Dashboard {
    /// The dashboard for this configuration, or `None` when it is off: not enabled, a bind that is
    /// not loopback, or a token that cannot be kept private (one warning).
    pub fn start(config: &Config, data_dir: &Path, secrets: &SecretVault) -> Option<Arc<Self>> {
        Self::start_with(config, data_dir, secrets, &SystemFolderAccess)
    }

    /// [`Dashboard::start`] with the folder restriction replaced (for tests).
    pub fn start_with(
        config: &Config,
        data_dir: &Path,
        secrets: &SecretVault,
        access: &dyn FolderAccess,
    ) -> Option<Arc<Self>> {
        if !config.dashboard.enabled || !is_loopback(&config.server.bind) {
            // A token left from an earlier run is still a secret to keep out of traffic files.
            if config.dashboard.capture
                && let Some(token) = read_token(data_dir)
            {
                secrets.insert(token.expose_secret());
            }
            return None;
        }
        let taken: HashSet<String> = config
            .profiles
            .values()
            .map(|p| p.token.expose_secret().to_string())
            .collect();
        let token = match load_or_create_token(data_dir, access, &taken) {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!("dashboard disabled: cannot keep its token private: {e}");
                return None;
            }
        };
        secrets.insert(token.expose_secret());

        let subscriptions = config
            .subscriptions
            .iter()
            .map(|(name, cfg)| SubscriptionView {
                name: name.clone(),
                kind: cfg.kind,
                store: TokenStore::new(data_dir, name.clone()),
            })
            .collect();

        Some(Arc::new(Self {
            token,
            bind: config.server.bind.clone(),
            port: config.server.port,
            started: Instant::now(),
            loaded_at: format_rfc3339_ms(SystemTime::now()),
            data_dir: data_dir.to_path_buf(),
            live: Arc::new(LiveRequests::default()),
            live_attempts: Arc::new(LiveAttempts::default()),
            traffic_index: Arc::new(Mutex::new(TrafficIndex::new(data_dir.join("traffic")))),
            subscriptions,
            refresh: Arc::new(RefreshGate::default()),
        }))
    }
}

/// Result of [`open_dashboard`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DashboardOutcome {
    /// Opened in the browser; holds the token-free page URL (`http://host:port/dashboard`).
    Opened(String),
    /// `--show`: holds the full URL including `#token=...`.
    Url(String),
}

/// Validate config, verify a running gateway is serving `/dashboard`, and open or return its URL.
pub async fn open_dashboard(
    cfg_path: &Path,
    cfg: &Config,
    data_dir: &Path,
    port_override: Option<u16>,
    show: bool,
    opener: &dyn BrowserOpener,
) -> Result<DashboardOutcome, String> {
    if !cfg.dashboard.enabled {
        return Err(format!(
            "dashboard is off in '{}' (set `[dashboard] enabled = true` and restart `gateway serve`)",
            cfg_path.display()
        ));
    }
    if !is_loopback(&cfg.server.bind) {
        return Err(format!(
            "dashboard is off when `[server] bind` ('{}') is not loopback",
            cfg.server.bind
        ));
    }

    let port = port_override.unwrap_or(cfg.server.port);
    let host = if cfg.server.bind.contains(':') && !cfg.server.bind.starts_with('[') {
        format!("[{}]", cfg.server.bind)
    } else {
        cfg.server.bind.clone()
    };
    let page_url = format!("http://{host}:{port}/dashboard");

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))?;

    match client.get(&page_url).send().await {
        Ok(resp)
            if matches!(
                resp.status(),
                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::UNAUTHORIZED
            ) =>
        {
            return Err(format!(
                "gateway is running on {host}:{port}, but the dashboard is off (restart `gateway serve` after enabling `[dashboard]`)"
            ));
        }
        Ok(resp) if !resp.status().is_success() => {
            return Err(format!(
                "unexpected HTTP {} from {page_url}",
                resp.status().as_u16()
            ));
        }
        Ok(_) => {}
        Err(_) => {
            if let Some(pid) = running_lock_pid(data_dir) {
                return Err(format!(
                    "gateway (PID {pid}) is running on '{}', but is not reachable at {page_url} (pass `--port` if started with a different port)",
                    data_dir.display()
                ));
            }
            return Err(format!(
                "gateway is not running on {host}:{port} (start it with `gateway serve`)"
            ));
        }
    }

    let token = read_token(data_dir).ok_or_else(|| {
        format!(
            "dashboard token not found at '{}' (restart `gateway serve` with `[dashboard] enabled = true`)",
            token_path(data_dir).display()
        )
    })?;

    let full_url = browser_url(&host, port, &token);
    if show {
        return Ok(DashboardOutcome::Url(full_url));
    }
    opener.open(&full_url)?;
    Ok(DashboardOutcome::Opened(page_url))
}

fn running_lock_pid(data_dir: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(data_dir.join("gateway.lock")).ok()?;
    let pid = text.trim().parse::<u32>().ok()?;
    crate::supervisor::job::is_process_alive(pid).then_some(pid)
}
