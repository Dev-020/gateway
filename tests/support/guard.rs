//! A running test server's lifetime: its shutdown signal and its data folder.

use std::time::Duration;

use tempfile::TempDir;
use tokio::sync::oneshot;

/// Holds a test server's shutdown sender and its data folder for as long as the test keeps it.
///
/// On drop it signals the shutdown first, then removes the folder, retrying until it is gone: the
/// server's conversation actors clean up their `work/<id>` folders as the server stops, and two
/// recursive deletes of one tree at once can leave `work/` behind on Windows.
pub struct ServerGuard {
    shutdown: Option<oneshot::Sender<()>>,
    data: Option<TempDir>,
}

impl ServerGuard {
    pub fn new(shutdown: oneshot::Sender<()>, data: TempDir) -> Self {
        Self {
            shutdown: Some(shutdown),
            data: Some(data),
        }
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(data) = self.data.take() {
            let path = data.path().to_path_buf();
            for _ in 0..50 {
                let _ = std::fs::remove_dir_all(&path);
                if !path.exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            drop(data);
        }
    }
}
