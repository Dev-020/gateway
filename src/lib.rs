//! The gateway: a local OpenAI-compatible endpoint that routes each run to an AI agent (Orion).

pub mod adapters;
pub mod api;
pub mod config;
pub mod config_edit;
pub mod conversations;
pub mod dashboard;
pub mod handoff;
pub mod keying;
pub mod keys;
pub mod launch;
pub mod outcome;
pub mod passthrough;
pub mod policy;
pub mod process;
pub mod profiles;
pub mod router;
pub mod secret;
pub mod serve_log;
pub mod subscriptions;
pub mod supervisor;
pub mod tool_ids;
pub mod toolcall;
pub mod traffic;
pub mod workspace;

use std::future::Future;
use std::path::{Path, PathBuf};

/// Guard that removes the lock file on clean shutdown.
pub struct LockGuard {
    path: PathBuf,
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Acquire the data folder lock `<data_dir>/gateway.lock` (Decision 10).
pub fn acquire_data_dir_lock(data_dir: &Path) -> Result<LockGuard, Box<dyn std::error::Error + Send + Sync>> {
    let lock_path = data_dir.join("gateway.lock");
    let current_pid = std::process::id();

    // Never leave an empty or partial lock visible.
    // Write PID to a temp file in the data folder and publish it atomically.
    let temp_lock = data_dir.join(format!(".lock_{}_{}.tmp", current_pid, rand::random::<u64>()));
    std::fs::write(&temp_lock, format!("{current_pid}\n"))?;

    let acquired = match std::fs::hard_link(&temp_lock, &lock_path) {
        Ok(()) => {
            let _ = std::fs::remove_file(&temp_lock);
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = std::fs::remove_file(&temp_lock);
            false
        }
        Err(_) => {
            if !lock_path.exists() {
                let _ = std::fs::rename(&temp_lock, &lock_path);
                true
            } else {
                let _ = std::fs::remove_file(&temp_lock);
                false
            }
        }
    };

    if !acquired {
        let content = std::fs::read_to_string(&lock_path).unwrap_or_default();
        if let Ok(existing_pid) = content.trim().parse::<u32>() {
            if supervisor::job::is_process_alive(existing_pid) {
                return Err(format!(
                    "another gateway instance (PID {existing_pid}) is running on data folder '{}'",
                    data_dir.display()
                )
                .into());
            }
        } else if let Ok(meta) = lock_path.metadata()
            && let Ok(modified) = meta.modified()
            && modified.elapsed().unwrap_or_default() < std::time::Duration::from_secs(3)
        {
            return Err(format!(
                "another gateway instance is currently acquiring lock on data folder '{}'",
                data_dir.display()
            )
            .into());
        }

        // Stale lock: take over atomically via temp file + rename
        let temp_takeover = data_dir.join(format!(".lock_{}_{}.tmp", current_pid, rand::random::<u64>()));
        std::fs::write(&temp_takeover, format!("{current_pid}\n"))?;
        std::fs::rename(&temp_takeover, &lock_path)?;
    }

    Ok(LockGuard { path: lock_path })
}

/// Sweep leftover folders under `<data_dir>/work/` (Decision 10).
pub fn sweep_work_dir(data_dir: &Path) -> Result<(), std::io::Error> {
    let work_dir = data_dir.join("work");
    let meta = match std::fs::symlink_metadata(&work_dir) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };

    // If work/ itself is a symlink or junction, don't sweep through it (log a warning).
    if meta.file_type().is_symlink() {
        tracing::warn!(
            "work directory '{}' is a symlink or junction; skipping sweep",
            work_dir.display()
        );
        return Ok(());
    }

    if !meta.is_dir() {
        return Ok(());
    }

    for entry in std::fs::read_dir(&work_dir)? {
        let entry = entry?;
        let ft = entry.file_type()?;
        let path = entry.path();
        if ft.is_symlink() {
            // On Windows a directory junction is removed with remove_dir, which doesn't touch the target.
            if std::fs::remove_dir(&path).is_err() {
                let _ = std::fs::remove_file(&path);
            }
        } else if ft.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Run the gateway server with an already acquired lock.
pub async fn serve_with_lock(
    config: config::Config,
    data_dir: std::path::PathBuf,
    listener: tokio::net::TcpListener,
    _lock_guard: LockGuard,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_with_shutdown(config, data_dir, listener, async {
        #[cfg(windows)]
        {
            use tokio::signal::windows::{ctrl_break, ctrl_c};
            let mut c = ctrl_c().ok();
            let mut b = ctrl_break().ok();
            tokio::select! {
                _ = async {
                    if let Some(ref mut c) = c {
                        c.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {},
                _ = async {
                    if let Some(ref mut b) = b {
                        b.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {},
            }
        }
        #[cfg(not(windows))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    })
    .await
}

/// Run the gateway server until Ctrl-C or Ctrl-Break is received.
pub async fn serve(
    config: config::Config,
    data_dir: std::path::PathBuf,
    listener: tokio::net::TcpListener,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // 1. Acquire data folder lock (Decision 10)
    let lock_guard = acquire_data_dir_lock(&data_dir)?;

    // 2. Assign self to kill-on-close job object (Decision 4)
    supervisor::job::ensure_process_job_object();

    // 3. Startup sweep: delete every folder under <data-dir>/work/ (Decision 10)
    if let Err(e) = sweep_work_dir(&data_dir) {
        tracing::warn!("startup sweep failed under '{}': {e}", data_dir.display());
    }

    // 4. Run server with graceful shutdown on Ctrl-C or Ctrl-Break
    serve_with_lock(config, data_dir, listener, lock_guard).await
}

/// Run the gateway server with a custom shutdown signal.
///
/// In-process servers (such as integration test harnesses) call this function directly;
/// it takes no lock, assigns no job object, and performs no startup sweep (Decisions 4 and 10).
pub async fn serve_with_shutdown<F>(
    config: config::Config,
    data_dir: std::path::PathBuf,
    listener: tokio::net::TcpListener,
    shutdown: F,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut config = config;
    // The dashboard checks the `Host` header's port: it is the one actually listened on.
    if config.dashboard.enabled
        && let Ok(addr) = listener.local_addr()
    {
        config.server.port = addr.port();
    }
    let app = api::router_with_data_dir(config, data_dir);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}
