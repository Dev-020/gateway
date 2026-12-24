//! Concurrency gate, cooldown tracking, and per-subscription runner for dashboard usage refresh.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::subscriptions::oauth::TokenStore;
use crate::subscriptions::{SubscriptionProvider, UsageSource};

/// Minimum gap between the starts of two refresh runs.
pub const REFRESH_COOLDOWN: Duration = Duration::from_secs(60);

/// Maximum wait allowed for a single subscription's `usage()` call.
pub const REFRESH_SUB_TIMEOUT: Duration = Duration::from_secs(30);

/// Why a new refresh run could not start right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshBlocked {
    /// Another refresh run is currently holding the permit.
    Busy,
    /// The previous run started less than the cooldown ago; holds seconds left (rounded up, >= 1).
    TooSoon(u64),
}

#[derive(Default)]
struct GateState {
    running: bool,
    last_started: Option<Instant>,
}

/// Enforces one refresh run at a time, spaced at least `cooldown` apart from each run's start.
pub struct RefreshGate {
    cooldown: Duration,
    state: Mutex<GateState>,
}

impl Default for RefreshGate {
    fn default() -> Self {
        Self::new(REFRESH_COOLDOWN)
    }
}

fn ceil_seconds(d: Duration) -> u64 {
    d.as_secs() + u64::from(d.subsec_nanos() > 0)
}

impl RefreshGate {
    pub fn new(cooldown: Duration) -> Self {
        Self {
            cooldown,
            state: Mutex::new(GateState::default()),
        }
    }

    /// Try to begin a refresh run at `now`. On success the returned permit clears `running` on drop.
    pub fn try_start(self: &Arc<Self>, now: Instant) -> Result<RefreshPermit, RefreshBlocked> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.running {
            return Err(RefreshBlocked::Busy);
        }
        if let Some(last) = state.last_started {
            let elapsed = now.saturating_duration_since(last);
            if elapsed < self.cooldown {
                return Err(RefreshBlocked::TooSoon(
                    ceil_seconds(self.cooldown - elapsed).max(1),
                ));
            }
        }
        state.running = true;
        state.last_started = Some(now);
        Ok(RefreshPermit {
            gate: Arc::clone(self),
        })
    }

    /// Remaining cooldown in whole seconds (rounded up), or `0` when a new run may start.
    pub fn retry_after_seconds(&self, now: Instant) -> u64 {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(last) = state.last_started else {
            return 0;
        };
        let elapsed = now.saturating_duration_since(last);
        if elapsed >= self.cooldown {
            0
        } else {
            ceil_seconds(self.cooldown - elapsed).max(1)
        }
    }
}

/// Holds the active refresh slot until dropped (including on task unwind).
pub struct RefreshPermit {
    gate: Arc<RefreshGate>,
}

impl std::fmt::Debug for RefreshPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshPermit").finish_non_exhaustive()
    }
}

impl Drop for RefreshPermit {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap_or_else(|e| e.into_inner());
        state.running = false;
    }
}

/// Per-subscription outcome returned by `POST /dashboard/api/usage/refresh`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RefreshStatus {
    Updated,
    Cached,
    Skipped,
    Failed,
}

impl RefreshStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Updated => "updated",
            Self::Cached => "cached",
            Self::Skipped => "skipped",
            Self::Failed => "failed",
        }
    }
}

/// One subscription's entry in the refresh response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RefreshEntry {
    pub name: String,
    pub result: RefreshStatus,
    pub note: Option<String>,
}

/// Target subscription to refresh.
pub struct RefreshTarget {
    pub name: String,
    pub store: TokenStore,
    pub provider: Option<Arc<dyn SubscriptionProvider>>,
}

/// Refresh all targets concurrently under `per_sub_timeout`, preserving input order.
pub async fn refresh_all(targets: Vec<RefreshTarget>, per_sub_timeout: Duration) -> Vec<RefreshEntry> {
    futures::future::join_all(
        targets
            .into_iter()
            .map(|target| refresh_one(target, per_sub_timeout)),
    )
    .await
}

/// Refresh one subscription under `per_sub_timeout` without calling `usage()` when not logged in
/// or when the login file cannot be read.
pub async fn refresh_one(target: RefreshTarget, per_sub_timeout: Duration) -> RefreshEntry {
    let RefreshTarget {
        name,
        store,
        provider,
    } = target;
    let name_for_timeout = name.clone();

    let run = async move {
        let entry = |result, note| RefreshEntry { name, result, note };

        match store.status().await {
            Ok(None) => return entry(RefreshStatus::Skipped, Some("not logged in".to_string())),
            Err(_) => {
                return entry(
                    RefreshStatus::Failed,
                    Some("could not read login state".to_string()),
                );
            }
            Ok(Some(_)) => {}
        }

        let Some(provider) = provider else {
            return entry(
                RefreshStatus::Failed,
                Some("subscription provider is not available".to_string()),
            );
        };

        let started_at = store.now_unix();
        let report = provider.usage().await;

        match report.source {
            Some(UsageSource::CachedAt(_)) => entry(RefreshStatus::Cached, report.note),
            Some(UsageSource::Live) if !report.windows.is_empty() => match store.read_usage_cache().await {
                Ok(Some(snap)) if snap.captured_at_unix >= started_at => {
                    entry(RefreshStatus::Updated, report.note)
                }
                _ => entry(
                    RefreshStatus::Failed,
                    Some("the new figures could not be saved".to_string()),
                ),
            },
            _ => entry(
                RefreshStatus::Failed,
                report
                    .note
                    .or_else(|| Some("no quota figures returned".to_string())),
            ),
        }
    };

    tokio::time::timeout(per_sub_timeout, run)
        .await
        .unwrap_or_else(|_| RefreshEntry {
            name: name_for_timeout,
            result: RefreshStatus::Failed,
            note: Some("timed out".to_string()),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use async_trait::async_trait;

    use crate::secret::Secret;
    use crate::subscriptions::oauth::{FolderAccess, OAuthTokenState, RateLimitSnapshot};
    use crate::subscriptions::{SubscriptionAttempt, SubscriptionRequest, UsageReport, UsageWindow};

    struct NoopAccess;

    impl FolderAccess for NoopAccess {
        fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
            Ok(())
        }
        fn restrict_file(&self, _file: &Path) -> Result<(), String> {
            Ok(())
        }
    }

    struct FakeSub {
        name: String,
        calls: Arc<AtomicUsize>,
        delay: Duration,
        store: Option<TokenStore>,
        save_at: Option<u64>,
        report: UsageReport,
    }

    #[async_trait]
    impl SubscriptionProvider for FakeSub {
        fn name(&self) -> &str {
            &self.name
        }

        async fn model_ids(&self) -> Vec<String> {
            Vec::new()
        }

        async fn attempt(&self, _model_id: &str, _req: SubscriptionRequest<'_>) -> SubscriptionAttempt {
            unreachable!("not used in refresh tests")
        }

        async fn usage(&self) -> UsageReport {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if let (Some(store), Some(ts)) = (&self.store, self.save_at) {
                let _ = store
                    .write_usage_cache(RateLimitSnapshot {
                        captured_at_unix: ts,
                        five_hour: None,
                        seven_day: None,
                        status: None,
                        reset_at_unix: None,
                        windows: self.report.windows.clone(),
                    })
                    .await;
            }
            self.report.clone()
        }
    }

    /// Answers only once every provider sharing the barrier has been called.
    struct BarrierSub {
        inner: FakeSub,
        barrier: Arc<tokio::sync::Barrier>,
    }

    #[async_trait]
    impl SubscriptionProvider for BarrierSub {
        fn name(&self) -> &str {
            self.inner.name()
        }

        async fn model_ids(&self) -> Vec<String> {
            Vec::new()
        }

        async fn attempt(&self, _model_id: &str, _req: SubscriptionRequest<'_>) -> SubscriptionAttempt {
            unreachable!("not used in refresh tests")
        }

        async fn usage(&self) -> UsageReport {
            self.barrier.wait().await;
            self.inner.usage().await
        }
    }

    fn sample_window() -> UsageWindow {
        UsageWindow {
            label: "5h".to_string(),
            used_percent: 25.0,
            remaining_percent: 75.0,
            reset_at: None,
        }
    }

    async fn save_login(store: &TokenStore) {
        store
            .save_login(OAuthTokenState {
                access: Secret::new("acc"),
                refresh: Secret::new("ref"),
                expires_at_unix: 99_999,
                account_label: None,
                project_id: None,
                eligibility: None,
            })
            .await
            .expect("save login");
    }

    #[test]
    fn gate_enforces_single_flight_and_60s_gap_from_start() {
        let gate = Arc::new(RefreshGate::default());
        let t0 = Instant::now();

        let permit = gate.try_start(t0).expect("first start allowed");
        assert_eq!(
            gate.try_start(t0 + Duration::from_secs(1)).err(),
            Some(RefreshBlocked::Busy)
        );
        assert_eq!(
            gate.try_start(t0 + Duration::from_secs(60)).err(),
            Some(RefreshBlocked::Busy)
        );
        assert_eq!(gate.retry_after_seconds(t0 + Duration::from_secs(15)), 45);

        // Dropping the permit clears `running`, while the 60s cooldown from t0 still applies.
        drop(permit);
        assert_eq!(
            gate.try_start(t0 + Duration::from_secs(15)).err(),
            Some(RefreshBlocked::TooSoon(45))
        );
        assert_eq!(
            gate.try_start(t0 + Duration::from_millis(59_001)).err(),
            Some(RefreshBlocked::TooSoon(1))
        );
        assert_eq!(gate.retry_after_seconds(t0 + Duration::from_secs(60)), 0);

        // Free again at exactly 60s.
        let p2 = gate
            .try_start(t0 + Duration::from_secs(60))
            .expect("allowed again at 60s");
        drop(p2);
    }

    #[test]
    fn permit_clears_running_on_panic() {
        let gate = Arc::new(RefreshGate::new(Duration::from_secs(60)));
        let t0 = Instant::now();
        let gate_c = Arc::clone(&gate);
        let panicked = std::panic::catch_unwind(move || {
            let _permit = gate_c.try_start(t0).expect("start");
            panic!("boom");
        });
        assert!(panicked.is_err());
        assert_eq!(
            gate.try_start(t0 + Duration::from_secs(5)).err(),
            Some(RefreshBlocked::TooSoon(55)),
            "running must be cleared even when the permit holder panics"
        );
    }

    #[tokio::test]
    async fn refresh_one_skips_unlogged_and_fails_on_unreadable_login_without_calling_usage() {
        let dir = tempfile::tempdir().unwrap();
        let unlogged_store = TokenStore::new(dir.path(), "unlogged").with_folder_access(Arc::new(NoopAccess));
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = Arc::new(FakeSub {
            name: "unlogged".to_string(),
            calls: Arc::clone(&calls),
            delay: Duration::ZERO,
            store: None,
            save_at: None,
            report: UsageReport {
                name: "unlogged".to_string(),
                windows: vec![sample_window()],
                source: Some(UsageSource::Live),
                note: None,
            },
        });
        let entry = refresh_one(
            RefreshTarget {
                name: "unlogged".to_string(),
                store: unlogged_store,
                provider: Some(provider),
            },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(entry.result, RefreshStatus::Skipped);
        assert_eq!(entry.note.as_deref(), Some("not logged in"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let bad_store = TokenStore::new(dir.path(), "bad").with_folder_access(Arc::new(NoopAccess));
        std::fs::create_dir_all(bad_store.subscriptions_dir()).unwrap();
        std::fs::write(bad_store.token_path(), "{not json").unwrap();
        let bad_calls = Arc::new(AtomicUsize::new(0));
        let bad_provider = Arc::new(FakeSub {
            name: "bad".to_string(),
            calls: Arc::clone(&bad_calls),
            delay: Duration::ZERO,
            store: None,
            save_at: None,
            report: UsageReport {
                name: "bad".to_string(),
                windows: vec![sample_window()],
                source: Some(UsageSource::Live),
                note: None,
            },
        });
        let bad_entry = refresh_one(
            RefreshTarget {
                name: "bad".to_string(),
                store: bad_store,
                provider: Some(bad_provider),
            },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(bad_entry.result, RefreshStatus::Failed);
        assert_eq!(bad_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn refresh_one_handles_timeout_cached_updated_unsaved_and_empty() {
        let dir = tempfile::tempdir().unwrap();
        let now = Arc::new(AtomicU64::new(10_000));
        let make_store = |name: &str| {
            let now_c = Arc::clone(&now);
            TokenStore::new(dir.path(), name)
                .with_folder_access(Arc::new(NoopAccess))
                .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)))
        };

        // Timeout
        let s_to = make_store("slow");
        save_login(&s_to).await;
        let slow = Arc::new(FakeSub {
            name: "slow".to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
            delay: Duration::from_millis(200),
            store: None,
            save_at: None,
            report: UsageReport {
                name: "slow".to_string(),
                windows: vec![sample_window()],
                source: Some(UsageSource::Live),
                note: None,
            },
        });
        let res_to = refresh_one(
            RefreshTarget {
                name: "slow".to_string(),
                store: s_to,
                provider: Some(slow),
            },
            Duration::from_millis(40),
        )
        .await;
        assert_eq!(res_to.result, RefreshStatus::Failed);
        assert_eq!(res_to.note.as_deref(), Some("timed out"));

        // CachedAt
        let s_cached = make_store("cached");
        save_login(&s_cached).await;
        let cached = Arc::new(FakeSub {
            name: "cached".to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
            delay: Duration::ZERO,
            store: None,
            save_at: None,
            report: UsageReport {
                name: "cached".to_string(),
                windows: vec![sample_window()],
                source: Some(UsageSource::CachedAt(9_900)),
                note: Some("rate limited (429); cached 1m ago".to_string()),
            },
        });
        let res_cached = refresh_one(
            RefreshTarget {
                name: "cached".to_string(),
                store: s_cached,
                provider: Some(cached),
            },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(res_cached.result, RefreshStatus::Cached);
        assert_eq!(
            res_cached.note.as_deref(),
            Some("rate limited (429); cached 1m ago")
        );

        // Updated (saved captured_at_unix >= started_at)
        let s_ok = make_store("ok");
        save_login(&s_ok).await;
        let ok = Arc::new(FakeSub {
            name: "ok".to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
            delay: Duration::ZERO,
            store: Some(s_ok.clone()),
            save_at: Some(10_000),
            report: UsageReport {
                name: "ok".to_string(),
                windows: vec![sample_window()],
                source: Some(UsageSource::Live),
                note: Some("note kept".to_string()),
            },
        });
        let res_ok = refresh_one(
            RefreshTarget {
                name: "ok".to_string(),
                store: s_ok,
                provider: Some(ok),
            },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(res_ok.result, RefreshStatus::Updated);
        assert_eq!(res_ok.note.as_deref(), Some("note kept"));

        // Live with windows, but saved cache is older than start -> failed
        let s_stale = make_store("stale");
        save_login(&s_stale).await;
        let stale = Arc::new(FakeSub {
            name: "stale".to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
            delay: Duration::ZERO,
            store: Some(s_stale.clone()),
            save_at: Some(9_999),
            report: UsageReport {
                name: "stale".to_string(),
                windows: vec![sample_window()],
                source: Some(UsageSource::Live),
                note: None,
            },
        });
        let res_stale = refresh_one(
            RefreshTarget {
                name: "stale".to_string(),
                store: s_stale,
                provider: Some(stale),
            },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(res_stale.result, RefreshStatus::Failed);
        assert_eq!(
            res_stale.note.as_deref(),
            Some("the new figures could not be saved")
        );

        // Live with empty windows and no note -> failed with default note
        let s_empty = make_store("empty");
        save_login(&s_empty).await;
        let empty = Arc::new(FakeSub {
            name: "empty".to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
            delay: Duration::ZERO,
            store: None,
            save_at: None,
            report: UsageReport {
                name: "empty".to_string(),
                windows: Vec::new(),
                source: Some(UsageSource::Live),
                note: None,
            },
        });
        let res_empty = refresh_one(
            RefreshTarget {
                name: "empty".to_string(),
                store: s_empty,
                provider: Some(empty),
            },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(res_empty.result, RefreshStatus::Failed);
        assert_eq!(res_empty.note.as_deref(), Some("no quota figures returned"));
    }

    #[tokio::test]
    async fn refresh_all_runs_concurrently_and_preserves_order() {
        let dir = tempfile::tempdir().unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let make = |name: &str| {
            let store = TokenStore::new(dir.path(), name).with_folder_access(Arc::new(NoopAccess));
            let s_c = store.clone();
            let p = Arc::new(BarrierSub {
                inner: FakeSub {
                    name: name.to_string(),
                    calls: Arc::new(AtomicUsize::new(0)),
                    delay: Duration::ZERO,
                    store: Some(s_c),
                    save_at: Some(u64::MAX / 2),
                    report: UsageReport {
                        name: name.to_string(),
                        windows: vec![sample_window()],
                        source: Some(UsageSource::Live),
                        note: None,
                    },
                },
                barrier: Arc::clone(&barrier),
            });
            (store, p)
        };
        let (s1, p1) = make("alpha");
        let (s2, p2) = make("beta");
        save_login(&s1).await;
        save_login(&s2).await;

        // Run one after the other and the first call waits alone until it times out.
        let out = refresh_all(
            vec![
                RefreshTarget {
                    name: "alpha".to_string(),
                    store: s1,
                    provider: Some(p1),
                },
                RefreshTarget {
                    name: "beta".to_string(),
                    store: s2,
                    provider: Some(p2),
                },
            ],
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(
            out.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            vec!["alpha", "beta"]
        );
        assert!(out.iter().all(|e| e.result == RefreshStatus::Updated));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn hung_login_read_times_out_and_releases_busy_permit() {
        use tokio::net::windows::named_pipe::ServerOptions;

        let pipe_dir = format!(r"\\.\pipe\gw_test_refresh_hung_{}", std::process::id());
        let pipe_path = format!(r"{pipe_dir}\subscriptions\hung.json");
        let server = ServerOptions::new()
            .first_pipe_instance(true)
            .access_inbound(false)
            .access_outbound(true)
            .create(&pipe_path)
            .expect("create named pipe");

        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let pipe_task = tokio::spawn(async move {
            let _ = server.connect().await;
            let _ = stop_rx.await;
            drop(server);
        });

        let gate = Arc::new(RefreshGate::default());
        let t0 = Instant::now();
        let permit = gate.try_start(t0).expect("initial permit");
        let target = RefreshTarget {
            name: "hung".to_string(),
            store: TokenStore::new(Path::new(&pipe_dir), "hung"),
            provider: None,
        };

        let handle = tokio::spawn(async move {
            let _permit = permit;
            refresh_all(vec![target], Duration::from_millis(80)).await
        });

        let res = tokio::time::timeout(Duration::from_millis(500), handle).await;
        let _ = stop_tx.send(());
        let _ = tokio::time::timeout(Duration::from_millis(500), pipe_task).await;

        let entries = res
            .expect("refresh_all hung past 500ms on stalled store.status()")
            .expect("task join");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].result, RefreshStatus::Failed);
        assert_eq!(entries[0].note.as_deref(), Some("timed out"));
        assert_eq!(
            gate.try_start(t0 + Duration::from_secs(1)).err(),
            Some(RefreshBlocked::TooSoon(59)),
            "busy state must be cleared after hung-disk timeout"
        );
    }
}
