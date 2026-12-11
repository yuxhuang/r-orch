//! Inbound operations supplied by the held native owner to the existing peer listener.
//!
//! No transport or file-engine dependency belongs here. Each call is a complete
//! authorized state phase. Implementations retain admitted writes across caller
//! cancellation, own native transactions/collectors/workspaces/fenced leases,
//! and return positive acknowledgements only after known commit. Peer identity
//! is routing metadata, never process custody or permission to retry.
use async_trait::async_trait;
use orch_core::{
    adapter::AgentEvent,
    error::{Error, Result},
    remote::RemoteOutcome,
};
use orch_domain::ReviewCriterion;

/// Dispatch capability shared with the owner. A transport root and its session
/// children can only be revoked; replacing a session never reopens an old one.
#[derive(Clone, Debug)]
pub struct PeerWorkerAdmission {
    open: std::sync::Arc<std::sync::atomic::AtomicBool>,
    transport: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
impl Default for PeerWorkerAdmission {
    fn default() -> Self {
        let open = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        Self {
            open: open.clone(),
            transport: open,
        }
    }
}
impl PeerWorkerAdmission {
    pub fn session(&self) -> Self {
        Self {
            open: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
            transport: self.transport.clone(),
        }
    }
    pub fn is_open(&self) -> bool {
        self.open.load(std::sync::atomic::Ordering::SeqCst)
            && self.transport.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub fn revoke(&self) {
        self.open.store(false, std::sync::atomic::Ordering::SeqCst);
    }
    /// Whether `other` is this very session under the same transport root: a
    /// clone of this capability is, and a capability minted for any other
    /// session is not, however its controller's identity reads. An owner that
    /// retained a capability at admission compares by this, so only the
    /// admitted session's own capability is ever served.
    pub fn same_session(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.open, &other.open)
            && std::sync::Arc::ptr_eq(&self.transport, &other.transport)
    }
}

/// Original operation errors and task join failures remain distinguishable.
#[derive(Debug, thiserror::Error)]
pub enum PeerWorkerCleanupFailure {
    #[error(transparent)]
    Operation(#[from] Error),
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
}

/// Owner-held transport drain. Cancelling a waiter never drops the join handle
/// or any completed typed errors. Repeated/concurrent drains return the same
/// retained results. The owner must keep this object until drain/report, and
/// must not drain it from its own PeerWorker::shutdown callback.
/// A task/callback panic retains its JoinError, but can lose operation errors
/// still local to that task. The all-errors guarantee covers returned errors,
/// not unwinding callbacks.
pub struct PeerWorkerCleanup {
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<Vec<PeerWorkerCleanupFailure>>>>,
    errors: std::sync::Mutex<Vec<std::sync::Arc<PeerWorkerCleanupFailure>>>,
}
impl PeerWorkerCleanup {
    pub fn new(task: tokio::task::JoinHandle<Vec<PeerWorkerCleanupFailure>>) -> Self {
        Self {
            task: tokio::sync::Mutex::new(Some(task)),
            errors: std::sync::Mutex::new(vec![]),
        }
    }
    pub async fn drain(&self) -> Vec<std::sync::Arc<PeerWorkerCleanupFailure>> {
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut() {
            let errors = match handle.await {
                Ok(errors) => errors,
                Err(error) => vec![PeerWorkerCleanupFailure::Join(error)],
            };
            self.errors
                .lock()
                .expect("native cleanup errors lock poisoned")
                .extend(errors.into_iter().map(std::sync::Arc::new));
            *task = None;
        }
        self.errors
            .lock()
            .expect("native cleanup errors lock poisoned")
            .clone()
    }
}

/// The connection-selected controller, never a payload-selected local principal.
#[derive(Clone, Debug)]
pub struct PeerController {
    pub instance_id: String,
    pub name: String,
    /// The owner must retain this capability and require it for dispatch, and
    /// serve only a caller that carries the retained capability itself
    /// ([`PeerWorkerAdmission::same_session`]), never the identity alone.
    /// Revocation is immediate and does not cancel already admitted writes.
    pub admission: PeerWorkerAdmission,
}

#[derive(Clone, Debug)]
pub struct PeerObservation {
    pub session: String,
    pub nonce: String,
}

/// Existing protocol operations, expressed without wire types. Key bytes and
/// original correlation must survive unchanged. Sync includes the whole active
/// set. An omitted key is not evidence that its process has exited.
#[derive(Clone, Debug)]
pub enum PeerWorkerRequest {
    Sync {
        active: Vec<String>,
    },
    Submit {
        exec_key: String,
        agent_id: String,
        from: String,
        prompt: String,
        title: String,
        priority: i64,
        review_criteria: Vec<ReviewCriterion>,
        goal_id: Option<String>,
        execution_authority: bool,
    },
    Attach {
        exec_key: String,
        after_seq: u64,
        challenge: Option<PeerObservation>,
    },
    Cancel {
        exec_key: String,
    },
    FinishedAck {
        exec_key: String,
    },
}

/// Unknown is a retained uncertainty, never a terminal result or a retry grant.
/// Refused is a known refusal with a safe public reason (no paths/error chain).
/// A running observation requires current original supervision. A terminal
/// observation requires a settled, drained mirror of the challenged session.
#[derive(Clone, Debug)]
pub enum PeerWorkerReply {
    Submitted {
        exec_key: String,
        worker_task_id: String,
        execution_session: Option<String>,
    },
    Refused {
        exec_key: String,
        reason: String,
    },
    State {
        exec_key: String,
        state: String,
        reason: Option<String>,
        worker_task_id: Option<String>,
        observation: Option<PeerObservation>,
    },
    Event {
        exec_key: String,
        seq: u64,
        event: AgentEvent,
    },
    Gap {
        exec_key: String,
    },
    Finished {
        exec_key: String,
        outcome: RemoteOutcome,
    },
    ObservedFinished {
        exec_key: String,
        worker_task_id: String,
        observation: PeerObservation,
        outcome: RemoteOutcome,
    },
    CancelAck {
        exec_key: String,
    },
}

#[async_trait]
pub trait PeerWorker: Send + Sync {
    /// Retain before transport admission. This is a required owner operation,
    /// not a detached cleanup task. Keep typed results through later drain/report.
    fn retain_transport(&self, cleanup: std::sync::Arc<PeerWorkerCleanup>);
    /// Fallible whole-owner startup, before binding or dialing any socket.
    async fn prepare(&self) -> Result<()>;
    /// Admission/takeover is serialized with all operations. Implementations
    /// validate the same held owner and publish dispatch eligibility here. Dispatch
    /// eligibility always requires the retained controller.admission.is_open().
    async fn connected(&self, controller: &PeerController) -> Result<()>;
    /// Disconnect revokes dispatch eligibility; it never implies child death.
    async fn disconnected(&self, controller: &PeerController) -> Result<()>;
    /// Err means uncertain/unavailable. The listener closes without fabricating
    /// an acknowledgement or reflecting the internal error to the peer.
    async fn handle(
        &self,
        controller: &PeerController,
        request: PeerWorkerRequest,
    ) -> Result<Vec<PeerWorkerReply>>;
    /// Complete pending replay/state/event delivery for this controller. Return
    /// only its own executions; retain terminal records until durable ack.
    async fn updates(&self, controller: &PeerController) -> Result<Vec<PeerWorkerReply>>;
    /// Stop admission and join retained state work. No inferred settlement or
    /// release on disconnect/drop; all uncertain rows remain with the owner.
    async fn shutdown(&self) -> Result<()>;
}
