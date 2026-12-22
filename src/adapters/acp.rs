//! A small hand-written ACP (Agent Client Protocol) client: JSON-RPC 2.0 over an agent process's
//! stdout lines (brief #007 decision 5).
//!
//! It does only what the AGY adapter needs: requests with ids and a pending-request table,
//! notifications, and answers to the agent's own requests. Messages are raw
//! [`serde_json::Value`]s, so no field is lost. There is no generic ACP layer.
//!
//! A reader task owns the process's stdout. For each message it:
//! - resolves the pending request for a response;
//! - answers a request from the agent at once through the [`RequestHandler`], so no agent request
//!   is ever left waiting, whether or not a turn is running;
//! - queues a notification (and a line that isn't JSON) for [`AcpClient::next_event`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::process::{AgentLaunch, AgentProcess, ProcessError, spawn_agent};

/// JSON-RPC error code for a method the receiver doesn't know.
pub const METHOD_NOT_FOUND: i64 = -32601;

/// A failed request.
#[derive(Debug, thiserror::Error)]
pub enum AcpError {
    /// The agent answered with a JSON-RPC error.
    #[error("agent error {code}: {message}")]
    Rpc { code: i64, message: String },
    /// The agent's process ended (or its stdout did) before the answer.
    #[error("agent process closed")]
    Closed,
    #[error("could not write to the agent: {0}")]
    Write(String),
}

/// Answers one request from the agent: `Ok(result)` or `Err((code, message))`.
pub type RequestHandler = Arc<dyn Fn(&str, &Value) -> Result<Value, (i64, String)> + Send + Sync>;

/// Something the agent sent that isn't an answer.
#[derive(Debug)]
pub enum Incoming {
    /// A notification, such as `session/update`.
    Notification { method: String, params: Value },
    /// A stdout line that was not valid JSON, or too long.
    BadLine(String),
}

type Pending = Arc<std::sync::Mutex<HashMap<u64, oneshot::Sender<Result<Value, AcpError>>>>>;

/// The client end of one agent process.
pub struct AcpClient {
    process: Arc<AgentProcess>,
    next_id: AtomicU64,
    pending: Pending,
    events: Mutex<mpsc::UnboundedReceiver<Incoming>>,
}

impl AcpClient {
    /// Spawn the agent and start reading it. `handler` answers the agent's own requests.
    pub fn spawn(launch: &AgentLaunch, handler: RequestHandler) -> Result<Self, ProcessError> {
        let process = Arc::new(spawn_agent(launch)?);
        let pending: Pending = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        let reader_process = process.clone();
        let reader_pending = pending.clone();
        tokio::spawn(async move {
            while let Some(msg) = reader_process.next_message_shared().await {
                match msg {
                    Ok(value) => dispatch(&reader_process, &reader_pending, &handler, &event_tx, value).await,
                    Err(e) => {
                        let _ = event_tx.send(Incoming::BadLine(e.to_string()));
                    }
                }
            }
            // Stdout ended: nothing will answer any more.
            let waiting: Vec<_> = reader_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain()
                .map(|(_, tx)| tx)
                .collect();
            for tx in waiting {
                let _ = tx.send(Err(AcpError::Closed));
            }
            // Dropping `event_tx` ends `next_event`.
        });

        Ok(Self {
            process,
            next_id: AtomicU64::new(1),
            pending,
            events: Mutex::new(event_rx),
        })
    }

    /// The OS process id, if known.
    pub fn pid(&self) -> Option<u32> {
        self.process.id()
    }

    /// Send a request; the receiver yields its response.
    pub async fn send_request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<oneshot::Receiver<Result<Value, AcpError>>, AcpError> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, tx);
        let line = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string();
        if let Err(e) = self.process.write_line_shared(&line).await {
            self.pending.lock().unwrap_or_else(|e| e.into_inner()).remove(&id);
            return Err(AcpError::Write(e.to_string()));
        }
        Ok(rx)
    }

    /// Send a request and wait for its response. Callers add their own timeout.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, AcpError> {
        let rx = self.send_request(method, params).await?;
        rx.await.unwrap_or(Err(AcpError::Closed))
    }

    /// Send a notification (no answer).
    pub async fn notify(&self, method: &str, params: Value) -> Result<(), AcpError> {
        let line = json!({"jsonrpc": "2.0", "method": method, "params": params}).to_string();
        self.process
            .write_line_shared(&line)
            .await
            .map_err(|e| AcpError::Write(e.to_string()))
    }

    /// The next notification or bad line; `None` once the agent's stdout has ended.
    pub async fn next_event(&self) -> Option<Incoming> {
        self.events.lock().await.recv().await
    }

    /// The next queued event, without waiting.
    pub async fn try_event(&self) -> Option<Incoming> {
        self.events.lock().await.try_recv().ok()
    }

    /// Throw away events nobody read (a stray update between turns).
    pub async fn drain_events(&self) {
        let mut rx = self.events.lock().await;
        while rx.try_recv().is_ok() {}
    }

    /// Close stdin, wait up to 2 s for the process to exit, then kill it.
    pub async fn stop(&self) {
        let _ = self.process.stop_shared().await;
    }

    /// Terminate the process at once.
    pub async fn kill(&self) {
        let _ = self.process.kill().await;
    }
}

async fn dispatch(
    process: &Arc<AgentProcess>,
    pending: &Pending,
    handler: &RequestHandler,
    events: &mpsc::UnboundedSender<Incoming>,
    value: Value,
) {
    let method = value.get("method").and_then(Value::as_str).map(str::to_string);
    let id = value.get("id").cloned().filter(|i| !i.is_null());
    match (method, id) {
        // A request from the agent: always answered.
        (Some(method), Some(id)) => {
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            let reply = match handler(&method, &params) {
                Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
                Err((code, message)) => {
                    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
                }
            };
            if let Err(e) = process.write_line_shared(&reply.to_string()).await {
                tracing::debug!(error = %e, "could not answer an agent request");
            }
        }
        (Some(method), None) => {
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            let _ = events.send(Incoming::Notification { method, params });
        }
        // A response to one of our requests.
        (None, Some(id)) => {
            let Some(id) = id.as_u64() else {
                return;
            };
            let waiter = pending.lock().unwrap_or_else(|e| e.into_inner()).remove(&id);
            if let Some(tx) = waiter {
                let outcome = match value.get("error") {
                    Some(err) => Err(AcpError::Rpc {
                        code: err.get("code").and_then(Value::as_i64).unwrap_or(0),
                        message: err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("agent error")
                            .to_string(),
                    }),
                    None => Ok(value.get("result").cloned().unwrap_or(Value::Null)),
                };
                let _ = tx.send(outcome);
            }
        }
        (None, None) => {}
    }
}
