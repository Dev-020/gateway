//! Supervisor state machine tests (brief #004 step S3; plan §4.5, §6.1).
//!
//! Uses tokio's paused clock (`#[tokio::test(start_paused = true)]`, `tokio::time::advance`),
//! never real multi-second sleeps.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use gateway::adapters::fake::{FakeAdapter, FakeAdapterBuilder};
use gateway::adapters::{Adapter, AgentEvent, AgentKind, AgentTurn};
use gateway::config::ServerConfig;
use gateway::keying::{Binding, BranchId, ConversationKey};
use gateway::policy::PolicyLevel;
use gateway::supervisor::{SessionState, Supervisor, SupervisorError};
use tokio::sync::{mpsc, oneshot};

fn test_binding(profile: &str, key: &str, branch: BranchId) -> Binding {
    Binding {
        key: ConversationKey {
            profile: profile.to_string(),
            key: key.to_string(),
        },
        branch,
        policy: PolicyLevel::ReadOnly,
        dirs: vec![PathBuf::from("/workspace")],
    }
}

fn test_server_config(max_resident: u32) -> ServerConfig {
    ServerConfig {
        max_resident_agents: max_resident,
        slot_wait_seconds: 60,
        evict_prefer_idle_seconds: 120,
        idle_stop_seconds: 1800,
        conversation_idle_seconds: 1800,
        start_timeout_seconds: 60,
        cancel_grace_seconds: 5,
        ..ServerConfig::default()
    }
}

/// 1. acquire is atomic (two concurrent acquires for one binding never share a Busy session).
#[tokio::test(start_paused = true)]
async fn test_acquire_is_atomic_two_concurrent_acquires_never_share_busy_session() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());
    let binding = test_binding("test", "conv_atomic", 0);

    // Acquire lease 1
    let lease1 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    assert_eq!(supervisor.session_state(&binding), Some(SessionState::Busy));

    // Concurrently try to acquire lease 2 for the SAME binding
    let sup_clone = supervisor.clone();
    let binding_clone = binding.clone();
    let acquire_task =
        tokio::spawn(async move { sup_clone.acquire(&binding_clone, AgentKind::Fake, false).await });

    // Yield to let the second acquire start and hit the lock/wait
    tokio::task::yield_now().await;
    assert!(
        !acquire_task.is_finished(),
        "task 2 must not acquire while task 1 holds lease"
    );

    // Drop lease 1; session transitions to Idle, waking task 2
    let handle1_id = lease1.handle.id.clone();
    drop(lease1);

    // Now task 2 finishes and acquires its lease
    let lease2 = acquire_task.await.unwrap().unwrap();
    assert_eq!(lease2.handle.id, handle1_id, "same resident session reused");
    assert_eq!(supervisor.session_state(&binding), Some(SessionState::Busy));
    assert!(!lease2.fresh, "reused idle session is not fresh");
}

/// 2. Eviction racing an acquire gets a fresh lease.
#[tokio::test(start_paused = true)]
async fn test_eviction_racing_an_acquire_gets_a_fresh_lease() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(1), fake.clone());

    let binding_a = test_binding("test", "conv_a", 0);
    let binding_b = test_binding("test", "conv_b", 0);

    // Session A is started, then released to Idle
    let lease_a1 = supervisor
        .acquire(&binding_a, AgentKind::Fake, false)
        .await
        .unwrap();
    let handle_a1_id = lease_a1.handle.id.clone();
    drop(lease_a1);
    assert_eq!(supervisor.session_state(&binding_a), Some(SessionState::Idle));

    // Now acquire Binding B on cap=1. This evicts Session A!
    let lease_b = supervisor
        .acquire(&binding_b, AgentKind::Fake, false)
        .await
        .unwrap();
    assert_eq!(
        supervisor.session_state(&binding_a),
        None,
        "session A was evicted"
    );

    // Release Binding B so a slot is free again
    drop(lease_b);

    // Binding A acquires again. Since session A was evicted, it must start fresh!
    let lease_a2 = supervisor
        .acquire(&binding_a, AgentKind::Fake, false)
        .await
        .unwrap();
    assert!(
        lease_a2.fresh,
        "evicted session racing acquire gets a fresh lease"
    );
    assert_ne!(
        lease_a2.handle.id, handle_a1_id,
        "must be a new process handle after eviction"
    );
}

/// 3. The full cap's eviction order (expired, then > 120 s, then LRU, including all 5 Idle within 120 s).
#[tokio::test(start_paused = true)]
async fn test_full_cap_eviction_order_expired_then_over_120s_then_lru() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());

    let b1 = test_binding("test", "conv_1", 0);
    let b2 = test_binding("test", "conv_2", 0);
    let b3 = test_binding("test", "conv_3", 0);
    let b4 = test_binding("test", "conv_4", 0);
    let b5 = test_binding("test", "conv_5", 0);

    // Fill all 5 slots and drop with staggered idle times
    let l1 = supervisor.acquire(&b1, AgentKind::Fake, false).await.unwrap();
    drop(l1);
    tokio::time::advance(Duration::from_secs(10)).await;

    let l2 = supervisor.acquire(&b2, AgentKind::Fake, false).await.unwrap();
    drop(l2);
    tokio::time::advance(Duration::from_secs(10)).await;

    let l3 = supervisor.acquire(&b3, AgentKind::Fake, false).await.unwrap();
    drop(l3);
    tokio::time::advance(Duration::from_secs(10)).await;

    let l4 = supervisor.acquire(&b4, AgentKind::Fake, false).await.unwrap();
    drop(l4);
    tokio::time::advance(Duration::from_secs(10)).await;

    let l5 = supervisor.acquire(&b5, AgentKind::Fake, false).await.unwrap();
    drop(l5);

    // Part A: All 5 are Idle within 120 s.
    // b1 has been idle longest (40 s). Acquiring b6 must evict b1 (LRU).
    let b6 = test_binding("test", "conv_6", 0);
    let l6 = supervisor.acquire(&b6, AgentKind::Fake, false).await.unwrap();
    assert_eq!(
        supervisor.session_state(&b1),
        None,
        "b1 must be evicted (LRU within 120s)"
    );
    assert_eq!(supervisor.session_state(&b2), Some(SessionState::Idle));
    assert_eq!(supervisor.session_state(&b3), Some(SessionState::Idle));
    assert_eq!(supervisor.session_state(&b4), Some(SessionState::Idle));
    assert_eq!(supervisor.session_state(&b5), Some(SessionState::Idle));
    drop(l6);

    // Part B: Advance time by 100s so b2 has been idle for 130s (> 120s).
    // Others have been idle < 120s.
    tokio::time::advance(Duration::from_secs(100)).await;
    let b7 = test_binding("test", "conv_7", 0);
    let l7 = supervisor.acquire(&b7, AgentKind::Fake, false).await.unwrap();
    assert_eq!(
        supervisor.session_state(&b2),
        None,
        "b2 must be evicted (idle > 120s)"
    );
    drop(l7);

    // Part C: Expired conversation is evicted first, ahead of older unexpired sessions.
    // Mark b5's conversation as expired even though it was idle less time than b3
    supervisor.mark_conversation_expired(&b5.key);
    let b8 = test_binding("test", "conv_8", 0);
    let l8 = supervisor.acquire(&b8, AgentKind::Fake, false).await.unwrap();
    assert_eq!(
        supervisor.session_state(&b5),
        None,
        "expired conversation b5 must be evicted first"
    );
    assert!(supervisor.session_state(&b3).is_some());
    drop(l8);
}

/// 4. All 5 Busy → a wait woken by a release, earlier conversations first, else 503 at 60 s.
#[tokio::test(start_paused = true)]
async fn test_all_busy_wait_woken_by_release_earlier_conversations_first_or_503() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());

    // Earlier conversation that previously had a turn
    let b_prior = test_binding("test", "conv_prior", 0);
    let l_prior = supervisor
        .acquire(&b_prior, AgentKind::Fake, false)
        .await
        .unwrap();
    drop(l_prior); // Had 1 turn!

    // Fill all 5 slots with Busy leases
    let b1 = test_binding("test", "b1", 0);
    let b2 = test_binding("test", "b2", 0);
    let b3 = test_binding("test", "b3", 0);
    let b4 = test_binding("test", "b4", 0);
    let b5 = test_binding("test", "b5", 0);

    let l1 = supervisor.acquire(&b1, AgentKind::Fake, false).await.unwrap();
    let _l2 = supervisor.acquire(&b2, AgentKind::Fake, false).await.unwrap();
    let _l3 = supervisor.acquire(&b3, AgentKind::Fake, false).await.unwrap();
    let _l4 = supervisor.acquire(&b4, AgentKind::Fake, false).await.unwrap();
    let _l5 = supervisor.acquire(&b5, AgentKind::Fake, false).await.unwrap();

    // Waiter 1: brand new conversation
    let sup1 = supervisor.clone();
    let b_new = test_binding("test", "conv_brand_new", 0);
    let task_new = tokio::spawn(async move { sup1.acquire(&b_new, AgentKind::Fake, false).await });

    tokio::task::yield_now().await;

    // Waiter 2: earlier conversation (has prior turn)
    let sup2 = supervisor.clone();
    let b_prior_clone = b_prior.clone();
    let task_prior = tokio::spawn(async move { sup2.acquire(&b_prior_clone, AgentKind::Fake, false).await });

    tokio::task::yield_now().await;

    // Release 1 slot (l1)
    drop(l1);

    // Waiter 2 (prior conversation) MUST be woken first and succeed!
    let res_prior = task_prior.await.unwrap();
    assert!(res_prior.is_ok(), "running conversation must be woken first");

    // Advance clock past 60 s (slot_wait_seconds)
    tokio::time::advance(Duration::from_secs(61)).await;

    // Waiter 1 times out with NoAgentSlot (503)
    let res_new = task_new.await.unwrap();
    assert_eq!(res_new.err(), Some(SupervisorError::NoAgentSlot));
}

/// 5. Starting and draining count against resident cap.
#[tokio::test(start_paused = true)]
async fn test_starting_and_draining_count_against_resident_cap() {
    let fake = Arc::new(
        FakeAdapterBuilder::new()
            .start_delay(Duration::from_secs(30))
            .build(),
    );
    let supervisor = Supervisor::new(test_server_config(2), fake.clone());

    // Slot 1: Starts in background and is Starting
    let sup1 = supervisor.clone();
    let b1 = test_binding("test", "conv_start", 0);
    let b1_clone = b1.clone();
    let task1 = tokio::spawn(async move { sup1.acquire(&b1_clone, AgentKind::Fake, false).await });
    tokio::task::yield_now().await;
    assert_eq!(supervisor.session_state(&b1), Some(SessionState::Starting));
    assert_eq!(supervisor.resident_count(), 1, "Starting counts");

    // Slot 2: Start without delay on another adapter or complete start
    tokio::time::advance(Duration::from_secs(30)).await;
    let l1 = task1.await.unwrap().unwrap();

    // Put Slot 1 into Draining
    let (drain_tx, drain_rx) = oneshot::channel::<()>();
    l1.into_drain(async move {
        let _ = drain_rx.await;
    });
    assert_eq!(supervisor.session_state(&b1), Some(SessionState::Draining));
    assert_eq!(supervisor.resident_count(), 1, "Draining counts");

    // Slot 2: start another session
    let b2 = test_binding("test", "conv_2", 0);
    let sup2 = supervisor.clone();
    let task2 = tokio::spawn(async move { sup2.acquire(&b2, AgentKind::Fake, false).await });
    tokio::task::yield_now().await;
    assert_eq!(supervisor.resident_count(), 2, "Draining + Starting = 2");

    // Third acquire must wait because Starting + Draining = 2 (cap full)
    let b3 = test_binding("test", "conv_3", 0);
    let sup3 = supervisor.clone();
    let task3 = tokio::spawn(async move { sup3.acquire(&b3, AgentKind::Fake, false).await });
    tokio::task::yield_now().await;
    assert!(!task3.is_finished(), "third acquire must wait when cap is full");

    // Finish drain and start
    let _ = drain_tx.send(());
    tokio::time::advance(Duration::from_secs(30)).await;
    let _l2 = task2.await.unwrap().unwrap();
}

/// 6. Idle unload stops sessions idle over configured limit.
#[tokio::test(start_paused = true)]
async fn test_idle_unload_stops_sessions_idle_over_configured_limit() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());

    let b1 = test_binding("test", "conv_unload", 0);
    let l1 = supervisor.acquire(&b1, AgentKind::Fake, false).await.unwrap();
    drop(l1);
    assert_eq!(supervisor.session_state(&b1), Some(SessionState::Idle));

    // Advance clock by 1801 s (> idle_stop_seconds = 1800)
    tokio::time::advance(Duration::from_secs(1801)).await;

    let unloaded = supervisor.unload_idle().await;
    assert_eq!(unloaded, 1);
    assert_eq!(supervisor.session_state(&b1), None);
    assert_eq!(fake.stop_count(), 1);
}

/// 7. Recycle after N turns at the next Idle.
#[tokio::test(start_paused = true)]
async fn test_recycle_after_n_turns_at_the_next_idle() {
    let fake = Arc::new(FakeAdapterBuilder::new().recycle_after_turns(2).build());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());
    let binding = test_binding("test", "conv_recycle", 0);

    // Turn 1
    let l1 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    drop(l1);
    assert_eq!(supervisor.session_state(&binding), Some(SessionState::Idle));
    assert_eq!(fake.stop_count(), 0, "not recycled after turn 1");

    // Turn 2
    let l2 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    // Dropping lease 2 reaches recycle_after_turns (2)
    drop(l2);

    // Yield to let the background stop complete
    tokio::task::yield_now().await;

    assert_eq!(
        fake.stop_count(),
        1,
        "session stopped and recycled after turn 2 at Idle"
    );
    assert_eq!(supervisor.session_state(&binding), None);

    // Turn 3 starts a fresh session
    let l3 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    assert!(l3.fresh, "recycled session starts fresh");
}

/// 8. Only Idle sessions are touched by eviction and recycling.
#[tokio::test(start_paused = true)]
async fn test_only_idle_sessions_are_touched_by_eviction_and_recycling() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(2), fake.clone());

    let b_busy = test_binding("test", "busy_conv", 0);
    let b_idle = test_binding("test", "idle_conv", 0);

    let l_busy = supervisor.acquire(&b_busy, AgentKind::Fake, false).await.unwrap();
    let l_idle = supervisor.acquire(&b_idle, AgentKind::Fake, false).await.unwrap();
    drop(l_idle); // Idle

    // Trigger eviction with third binding
    let b_new = test_binding("test", "new_conv", 0);
    let _l_new = supervisor.acquire(&b_new, AgentKind::Fake, false).await.unwrap();

    // Idle session was evicted; Busy session is untouched
    assert_eq!(supervisor.session_state(&b_idle), None);
    assert_eq!(supervisor.session_state(&b_busy), Some(SessionState::Busy));

    drop(l_busy);
}

/// 9. The drain releases on the end event, and with #ignore-cancel only after the grace and a stop.
#[tokio::test(start_paused = true)]
async fn test_drain_releases_on_end_event_and_with_ignore_cancel_only_after_grace_and_stop() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());

    // Case A: Drain releases on turn end event within grace
    let b1 = test_binding("test", "drain_clean", 0);
    let l1 = supervisor.acquire(&b1, AgentKind::Fake, false).await.unwrap();
    let (tx1, rx1) = oneshot::channel::<()>();
    l1.into_drain(async move {
        let _ = rx1.await;
    });
    assert_eq!(supervisor.session_state(&b1), Some(SessionState::Draining));

    // Turn end event signals after 1s (< grace 5s)
    tokio::time::advance(Duration::from_secs(1)).await;
    let _ = tx1.send(());
    tokio::task::yield_now().await;

    assert_eq!(supervisor.session_state(&b1), Some(SessionState::Idle));
    assert_eq!(fake.stop_count(), 0, "session was not killed");

    // Case B: With #ignore-cancel, turn does not end; grace expires and kills session
    let b2 = test_binding("test", "drain_kill", 0);
    let l2 = supervisor.acquire(&b2, AgentKind::Fake, false).await.unwrap();

    // Turn runs in background with #ignore-cancel and #slow 10000
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let fake_clone = fake.clone();
    let handle = l2.handle.clone();
    let send_task = tokio::spawn(async move {
        fake_clone
            .send(&handle, AgentTurn::full("#ignore-cancel #slow 10000"), out_tx)
            .await
    });

    // Wait until the slow turn starts
    let _ = out_rx.recv().await;

    // Client cancel arrives
    let _ = fake.cancel(&l2.handle).await;

    // Hand into drain with the turn task
    l2.into_drain(async move {
        let _ = send_task.await;
    });

    // Let the drain task start and register its sleep timer
    tokio::task::yield_now().await;

    // Advance clock past grace period (cancel_grace_seconds = 5s)
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::task::yield_now().await;

    assert_eq!(fake.stop_count(), 1, "killed after grace period");
    assert_eq!(supervisor.session_state(&b2), None);
}

/// 10. A start timeout triggers an agent error.
#[tokio::test(start_paused = true)]
async fn test_start_timeout_triggers_agent_error() {
    let fake = Arc::new(
        FakeAdapterBuilder::new()
            .start_delay(Duration::from_secs(70))
            .build(),
    );
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());
    let binding = test_binding("test", "conv_timeout", 0);

    let sup_clone = supervisor.clone();
    let b_clone = binding.clone();
    let task = tokio::spawn(async move { sup_clone.acquire(&b_clone, AgentKind::Fake, false).await });

    tokio::task::yield_now().await;
    assert_eq!(supervisor.session_state(&binding), Some(SessionState::Starting));

    // Advance clock past 60s start timeout
    tokio::time::advance(Duration::from_secs(61)).await;

    let res = task.await.unwrap();
    assert_eq!(res.err(), Some(SupervisorError::StartTimeout));
    assert_eq!(supervisor.resident_count(), 0, "Starting slot was cleaned up");
}

/// 11. Stale-generation events are dropped.
#[tokio::test(start_paused = true)]
async fn test_stale_generation_events_dropped() {
    let fake = Arc::new(FakeAdapter::default());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());
    let binding = test_binding("test", "conv_gen", 0);

    // Initial acquire at generation 1
    let l1 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    assert_eq!(l1.generation, 1);
    drop(l1);

    // Check filter directly
    let ev = AgentEvent::TextDelta("hello".to_string());
    assert!(supervisor.filter_event(&binding, 1, ev.clone()).is_some());
    assert!(supervisor.filter_event(&binding, 0, ev.clone()).is_none());

    // Channel wrapper test
    let (client_tx, mut client_rx) = mpsc::channel(16);
    let filter_tx = supervisor.wrap_event_channel(binding.clone(), 1, client_tx);

    // Send generation 1 event -> delivered
    filter_tx.send(ev.clone()).await.unwrap();
    let received = client_rx.recv().await.unwrap();
    match received {
        AgentEvent::TextDelta(s) => assert_eq!(s, "hello"),
        _ => panic!("unexpected event"),
    }

    // Force restart / new generation
    let fake_unsupported = Arc::new(FakeAdapterBuilder::new().new_context_support(false).build());
    supervisor.register_adapter(fake_unsupported);
    let l2 = supervisor.acquire(&binding, AgentKind::Fake, true).await.unwrap();
    assert_eq!(l2.generation, 2);

    // Now old generation 1 event sent through filter_tx is dropped
    filter_tx
        .send(AgentEvent::TextDelta("stale".to_string()))
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert!(client_rx.try_recv().is_err(), "stale event must be dropped");

    drop(l2);
}

/// 12. new_context used when supported, a restart when not.
#[tokio::test(start_paused = true)]
async fn test_new_context_used_when_supported_restart_when_not() {
    // Part A: new_context supported (true)
    let fake_supported = Arc::new(FakeAdapterBuilder::new().new_context_support(true).build());
    let sup_a = Supervisor::new(test_server_config(5), fake_supported.clone());
    let binding_a = test_binding("test", "conv_new_ctx", 0);

    let l_a1 = sup_a.acquire(&binding_a, AgentKind::Fake, false).await.unwrap();
    let handle_a1 = l_a1.handle.id.clone();
    drop(l_a1);

    // Acquire with need_clean = true
    let l_a2 = sup_a.acquire(&binding_a, AgentKind::Fake, true).await.unwrap();
    assert_eq!(l_a2.handle.id, handle_a1, "same session handle reused");
    assert!(
        fake_supported.new_context_called(&handle_a1),
        "new_context was called"
    );
    assert_eq!(fake_supported.stop_count(), 0, "session was not stopped");
    assert!(l_a2.fresh, "clean context gives fresh lease");
    drop(l_a2);

    // Part B: new_context unsupported (false) -> restart session
    let fake_unsupported = Arc::new(FakeAdapterBuilder::new().new_context_support(false).build());
    let sup_b = Supervisor::new(test_server_config(5), fake_unsupported.clone());
    let binding_b = test_binding("test", "conv_no_ctx", 0);

    let l_b1 = sup_b.acquire(&binding_b, AgentKind::Fake, false).await.unwrap();
    let handle_b1 = l_b1.handle.id.clone();
    drop(l_b1);

    // Acquire with need_clean = true -> fails new_context and restarts
    let l_b2 = sup_b.acquire(&binding_b, AgentKind::Fake, true).await.unwrap();
    assert_ne!(l_b2.handle.id, handle_b1, "restarted session has new handle");
    assert_eq!(fake_unsupported.stop_count(), 1, "old session stopped");
    assert_eq!(l_b2.generation, 2, "generation incremented");
    assert!(l_b2.fresh, "fresh lease on restart");
    drop(l_b2);
}

/// A2 test: ReplaceMismatchKind must stop a session with ITS OWN kind's adapter (record.kind).
#[derive(Clone)]
struct KindWrapper(Arc<FakeAdapter>, AgentKind);

#[async_trait::async_trait]
impl gateway::adapters::Adapter for KindWrapper {
    fn kind(&self) -> AgentKind {
        self.1.clone()
    }
    async fn start(
        &self,
        spec: &gateway::adapters::SessionSpec,
    ) -> Result<gateway::adapters::SessionHandle, Box<dyn std::error::Error + Send + Sync>> {
        self.0.start(spec).await
    }
    async fn send(
        &self,
        s: &gateway::adapters::SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<gateway::adapters::TurnOutcome, Box<dyn std::error::Error + Send + Sync>> {
        self.0.send(s, turn, out).await
    }
    async fn cancel(
        &self,
        s: &gateway::adapters::SessionHandle,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.0.cancel(s).await
    }
    async fn stop(
        &self,
        s: gateway::adapters::SessionHandle,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.0.stop(s).await
    }
    async fn new_context(
        &self,
        s: &gateway::adapters::SessionHandle,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        self.0.new_context(s).await
    }
    fn capabilities(&self) -> gateway::adapters::Capabilities {
        self.0.capabilities()
    }
    async fn health(&self) -> gateway::adapters::Health {
        self.0.health().await
    }
}

#[tokio::test(start_paused = true)]
async fn test_a2_replace_mismatch_kind_stops_with_own_adapter() {
    let fake1 = Arc::new(FakeAdapter::default());
    let fake2 = Arc::new(FakeAdapter::default());

    let supervisor = Supervisor::new(test_server_config(5), fake1.clone());
    supervisor.register_adapter(Arc::new(KindWrapper(fake2.clone(), AgentKind::Pi)));

    let binding = test_binding("test", "mismatch_kind", 0);

    // Acquire session with Fake
    let l1 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    drop(l1); // Session is now Idle under AgentKind::Fake

    // Now acquire same binding with Pi
    let l2 = supervisor.acquire(&binding, AgentKind::Pi, false).await.unwrap();
    drop(l2);

    assert_eq!(
        fake1.stop_count(),
        1,
        "the old session (Fake) must be stopped by fake1 (its own adapter)"
    );
    assert_eq!(
        fake2.stop_count(),
        0,
        "the new adapter (Pi / fake2) must not be asked to stop the old Fake session"
    );
}

/// A4 test: Returning key is removed from expired_conversations and no longer first to evict.
#[tokio::test(start_paused = true)]
async fn test_a4_returning_key_removed_from_expired_conversations() {
    let fake = Arc::new(FakeAdapter::default());
    // cap = 2
    let supervisor = Supervisor::new(test_server_config(2), fake.clone());

    let b1 = test_binding("test", "returning_key", 0);
    let b2 = test_binding("test", "other_key", 0);
    let b3 = test_binding("test", "third_key", 0);

    // b1 acquires and drops
    let l1 = supervisor.acquire(&b1, AgentKind::Fake, false).await.unwrap();
    drop(l1);

    // Mark b1 as expired
    supervisor.mark_conversation_expired(&b1.key);

    // b2 acquires and drops; idle since t = 0
    let l2 = supervisor.acquire(&b2, AgentKind::Fake, false).await.unwrap();
    drop(l2);

    // Advance time by 50 seconds so b2 has been idle for 50s
    tokio::time::advance(Duration::from_secs(50)).await;

    // b1 acquires AGAIN (a returning conversation!) and drops; idle since t = 50s
    let l1_again = supervisor.acquire(&b1, AgentKind::Fake, false).await.unwrap();
    drop(l1_again);

    // Advance time by 5 seconds.
    // Status now:
    // b2: idle for 55s
    // b1: idle for 5s (much more recently used)
    tokio::time::advance(Duration::from_secs(5)).await;

    // Cap is 2. Both slots are filled (b1 and b2).
    // Now acquire b3: one session must be evicted!
    // If b1 was still marked expired (b83b37f bug), b1 is evicted first despite being recently used.
    // If b1 was removed from expired_conversations on return, b2 is evicted (LRU: 55s > 5s).
    let l3 = supervisor.acquire(&b3, AgentKind::Fake, false).await.unwrap();
    drop(l3);

    assert_eq!(
        supervisor.session_state(&b2),
        None,
        "b2 (idle 55s) must be evicted; returning b1 (idle 5s) must not be treated as expired"
    );
    assert_eq!(
        supervisor.session_state(&b1),
        Some(SessionState::Idle),
        "returning key b1 must remain resident"
    );
    // Part B: verify prune clears expired state when no resident sessions exist
    let b_prune = test_binding("test", "prune_key", 0);
    let l_prune = supervisor
        .acquire(&b_prune, AgentKind::Fake, false)
        .await
        .unwrap();
    drop(l_prune);
    assert_eq!(supervisor.conversation_turns(&b_prune.key), Some(1));

    // Mark expired
    supervisor.mark_conversation_expired(&b_prune.key);
    assert!(supervisor.is_conversation_expired(&b_prune.key));

    // While b_prune is resident, prune does NOT clear it
    supervisor.prune_conversation_state(&b_prune.key);
    assert!(
        supervisor.is_conversation_expired(&b_prune.key),
        "resident key is not pruned"
    );

    // Evict b_prune by filling slots with other bindings
    let b_fill1 = test_binding("test", "fill1", 0);
    let b_fill2 = test_binding("test", "fill2", 0);
    let l_f1 = supervisor
        .acquire(&b_fill1, AgentKind::Fake, false)
        .await
        .unwrap();
    drop(l_f1);
    let l_f2 = supervisor
        .acquire(&b_fill2, AgentKind::Fake, false)
        .await
        .unwrap();
    drop(l_f2);
    // Now b_prune has been evicted
    assert_eq!(supervisor.session_state(&b_prune), None);

    // Now prune b_prune: clears expired state and conversation turns
    supervisor.prune_conversation_state(&b_prune.key);
    assert!(!supervisor.is_conversation_expired(&b_prune.key));
    assert_eq!(supervisor.conversation_turns(&b_prune.key), None);
}

/// A1 test: When the highest-priority waiter has timed out / cancelled, releasing a slot
/// must NOT lose the wake-up for subsequent waiters in line.
#[tokio::test(start_paused = true)]
async fn test_a1_no_lost_wakeups_on_dead_waiter() {
    let fake = Arc::new(FakeAdapter::default());
    let mut config = test_server_config(1);
    config.slot_wait_seconds = 10;
    let supervisor = Supervisor::new(config, fake.clone());

    let b0 = test_binding("test", "occupier", 0);
    let b1 = test_binding("test", "timed_out_waiter", 0);
    let b2 = test_binding("test", "live_waiter", 0);

    // Occupy the only slot
    let l0 = supervisor.acquire(&b0, AgentKind::Fake, false).await.unwrap();

    // Task 1: waiter with a 2-second timeout
    let sup1 = supervisor.clone();
    let b1_clone = b1.clone();
    let task1 = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(2),
            sup1.acquire(&b1_clone, AgentKind::Fake, false),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Task 2: waiter with a 10-second timeout
    let sup2 = supervisor.clone();
    let b2_clone = b2.clone();
    let task2 = tokio::spawn(async move { sup2.acquire(&b2_clone, AgentKind::Fake, false).await });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Advance clock by 3 seconds: Task 1 times out and its future is aborted/dropped!
    tokio::time::sleep(Duration::from_secs(3)).await;
    let res1 = task1.await.unwrap();
    assert!(res1.is_err(), "task 1 must have timed out");

    // Now drop l0, freeing the slot!
    drop(l0);

    // Advance clock a bit for task2 to receive the wake-up
    tokio::time::sleep(Duration::from_millis(50)).await;

    let l2 = task2.await.unwrap();
    assert!(
        l2.is_ok(),
        "live waiter must be woken even if an earlier waiter cancelled/timed out"
    );
}

/// A1 test: 20 concurrent waiters on cap 2 with retries on draining bindings mixed in,
/// tested across 50 iterations on the paused clock. Every waiter is served without lost wake-ups.
#[tokio::test(start_paused = true)]
async fn test_a1_concurrent_waiters_and_retries_50_iterations() {
    for iter in 0..50 {
        let fake = Arc::new(FakeAdapter::default());
        let mut config = test_server_config(2); // cap = 2
        config.slot_wait_seconds = 100;
        config.cancel_grace_seconds = 50;
        let supervisor = Supervisor::new(config, fake.clone());

        // We have 20 tasks:
        // Tasks 0..10 use bindings b0..b9.
        // Tasks 10..19 are retries on bindings b0..b4 (which may be busy or draining).
        let mut handles = Vec::new();
        let mut drain_notifiers = Vec::new();

        for i in 0..20 {
            let sup = supervisor.clone();
            let binding_idx = if i < 10 { i } else { i % 5 };
            let binding = test_binding("test", &format!("a1_key_{}", binding_idx), 0);
            let is_draining_starter = i == 0 || i == 1;

            let (tx_drain, rx_drain) = tokio::sync::oneshot::channel::<()>();
            if is_draining_starter {
                drain_notifiers.push(tx_drain);
            }

            let handle = tokio::spawn(async move {
                let lease = sup.acquire(&binding, AgentKind::Fake, false).await?;
                if is_draining_starter {
                    lease.into_drain(async move {
                        let _ = rx_drain.await;
                    });
                } else {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    drop(lease);
                }
                Ok::<(), gateway::supervisor::SupervisorError>(())
            });
            handles.push(handle);
        }

        // Advance time and yield to let all 20 tasks queue up
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Finish the draining sessions so their retries can acquire
        for tx in drain_notifiers {
            let _ = tx.send(());
        }

        // Advance paused clock incrementally to let all waiters finish their 10ms turns
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Await all 20 tasks; every single waiter must have been served!
        for (i, h) in handles.into_iter().enumerate() {
            let res = h.await.unwrap();
            assert!(
                res.is_ok(),
                "iter {}: task {} failed to acquire: {:?}",
                iter,
                i,
                res.err()
            );
        }
    }
}

/// A3 test: A lease release (its Drop and background drain task) must check
/// record.generation == self.generation before modifying or releasing the record.
#[tokio::test(start_paused = true)]
async fn test_a3_stale_lease_release_leaves_newer_session_alone() {
    let fake = Arc::new(FakeAdapterBuilder::new().new_context_support(false).build());
    let supervisor = Supervisor::new(test_server_config(5), fake.clone());
    let binding = test_binding("test", "stale_lease", 0);

    let l1 = supervisor
        .acquire(&binding, AgentKind::Fake, false)
        .await
        .unwrap();
    assert_eq!(l1.generation, 1);
    let stale_l1 = l1.clone_for_test();
    // Drop original l1 normally; session becomes Idle, turns = 1
    drop(l1);
    assert_eq!(supervisor.session_state(&binding), Some(SessionState::Idle));
    assert_eq!(supervisor.session_turns(&binding), Some(1));

    // Restart session to create generation 2
    let l2 = supervisor.acquire(&binding, AgentKind::Fake, true).await.unwrap();
    assert_eq!(l2.generation, 2);
    assert_eq!(supervisor.session_state(&binding), Some(SessionState::Busy));
    assert_eq!(supervisor.session_turns(&binding), Some(0));

    // Drop stale lease from generation 1!
    drop(stale_l1);

    // On b83b37f, dropping stale_l1 mutates generation 2's record: turns becomes 1, state becomes Idle!
    // With generation check, stale lease drop has no effect on generation 2!
    assert_eq!(
        supervisor.session_state(&binding),
        Some(SessionState::Busy),
        "stale lease drop must not transition newer session from Busy to Idle"
    );
    assert_eq!(
        supervisor.session_turns(&binding),
        Some(0),
        "stale lease drop must not increment turns on newer session"
    );

    drop(l2);
}
