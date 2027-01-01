//! Network-independent peer boundary. A link owns streams across reconnects;
//! losing a socket must never finish an execution or trigger a retry.

use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use orch_domain::{
    AdapterErrorKind, Message, RemotePhase, ReviewCriterion, ReviewResult, TokenUsage,
};
use serde::{Deserialize, Serialize};

use crate::adapter::AgentEvent;
use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RemoteOutcome {
    Succeeded {
        summary: String,
        files_changed: Vec<String>,
        branch: Option<String>,
        review_results: Option<Vec<ReviewResult>>,
        tokens: Option<TokenUsage>,
    },
    ReviewFailed {
        summary: String,
        review_results: Vec<ReviewResult>,
    },
    IntegrationFailed {
        summary: String,
        info: String,
    },
    Failed {
        error: String,
        error_kind: Option<AdapterErrorKind>,
    },
    Cancelled {
        reason: String,
    },
}

impl RemoteOutcome {
    pub fn requires_review(&self) -> bool {
        matches!(
            self,
            Self::ReviewFailed { .. } | Self::IntegrationFailed { .. }
        )
    }

    /// Project the proof-bearing reply into the ordinary run finish fields.
    /// Review and integration failures leave a successful run for review.
    pub fn finish_fields(
        &self,
        finished_at: String,
    ) -> (
        crate::store::finish::RunOutcome,
        Option<crate::store::finish::RunResult>,
    ) {
        use crate::store::finish::{RunOutcome, RunResult};
        use orch_domain::RunStatus;
        let mut run = RunOutcome {
            status: RunStatus::Succeeded,
            finished_at,
            error: None,
            error_kind: None,
            tokens: None,
        };
        let summary = match self {
            Self::Succeeded {
                summary, tokens, ..
            } => {
                run.tokens = *tokens;
                Some(summary)
            }
            Self::ReviewFailed { summary, .. } | Self::IntegrationFailed { summary, .. } => {
                Some(summary)
            }
            Self::Failed { error, error_kind } => {
                run.status = RunStatus::Failed;
                run.error = Some(error.clone());
                run.error_kind = *error_kind;
                None
            }
            Self::Cancelled { reason } => {
                run.status = RunStatus::Cancelled;
                run.error = Some(reason.clone());
                None
            }
        };
        (
            run,
            summary.map(|summary| RunResult {
                summary: summary.clone(),
            }),
        )
    }
}

#[derive(Debug, Clone)]
pub struct RemoteSubmit {
    pub alias: String,
    pub exec_key: String,
    /// Worker-local id, with no `@` suffix.
    pub agent_id: String,
    pub from: String,
    pub prompt: String,
    pub title: String,
    pub priority: i64,
    pub review_criteria: Vec<ReviewCriterion>,
    pub goal_id: Option<String>,
}

/// What the worker last said about an execution that has not finished. The
/// controller shows it instead of claiming the peer is running the work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePhaseUpdate {
    pub phase: RemotePhase,
    /// The mirror's task id on the worker, once it has named one.
    pub worker_task_id: Option<String>,
    /// The worker's explanation, verbatim. Display only.
    pub reason: Option<String>,
}

impl RemotePhaseUpdate {
    pub fn new(phase: RemotePhase) -> Self {
        Self {
            phase,
            worker_task_id: None,
            reason: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum RemoteRunEvent {
    /// An event from the worker's own run. Proof the agent is executing.
    Event(AgentEvent),
    /// Native peer progress carrying the sequence assigned by the worker.
    Numbered {
        seq: u64,
        event: AgentEvent,
    },
    /// Progress the *controller* synthesized about the link itself, such as
    /// "queued on 2com". It is logged like any other progress and must never
    /// be read as evidence that the worker started anything: taking it as
    /// such is what made an approval-held mirror show up as `RUN`.
    Hint(AgentEvent),
    /// The worker acknowledged, queued or started the execution. Never an
    /// outcome: the phase only ever moves a view, not a task's status.
    Phase(RemotePhaseUpdate),
    Finished(RemoteOutcome),
    /// A successful sync proved the worker has lost the execution record.
    /// Unlike a known failure, this must never be retried automatically.
    Unknown,
}

impl RemoteRunEvent {
    /// A native collector may use this controller-generated hint to request an
    /// observation. The worker's unchallenged outcome is deliberately discarded.
    pub fn terminal_hint(timestamp: String) -> Self {
        Self::Hint(AgentEvent::new(
            crate::adapter::AgentEventKind::Output,
            timestamp,
            serde_json::json!({"text": "peer reported completion", "remote_state": "finished"}),
        ))
    }

    pub fn is_terminal_hint(&self) -> bool {
        matches!(self, Self::Hint(event) if event.data.get("remote_state").and_then(serde_json::Value::as_str) == Some("finished"))
    }
}

pub struct RemoteExecuteHandle {
    /// Always zero. This is a peer execution, never a local process handle.
    pub pid: u32,
    pub events: BoxStream<'static, RemoteRunEvent>,
}

/// Cancellation still awaiting proof that the worker stopped the execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRemoteCancellation {
    pub alias: String,
    pub exec_key: String,
}

#[async_trait]
pub trait RemoteBridge: Send + Sync {
    /// Called only after the pid-less running entry is durable. Register and
    /// enqueue synchronously; do not wait for a socket or an acknowledgement.
    /// The stream stays open during link failures. Err means no request was
    /// enqueued. The owner retains its entry for sync rather than risking a
    /// duplicate effect. Submit and cancel must preserve enqueue order.
    fn submit(&self, request: RemoteSubmit) -> Result<RemoteExecuteHandle>;
    /// Re-register an execution that outlived this controller, from a
    /// reservation that was already durable. The request is **not** sent
    /// again: the worker owns the execution, and the first sync of the next
    /// session says what became of it. Registering it is also what keeps that
    /// sync from reading the live mirror as an orphan and cancelling it.
    fn rehydrate(&self, _alias: &str, _exec_key: &str) -> Result<RemoteExecuteHandle> {
        Err(Error::invalid_arguments(
            "Remote peer runtime is not installed",
        ))
    }
    /// Enqueue promptly and preserve submit order; never await the network
    /// while the controller is holding its state mutex.
    async fn cancel(&self, alias: &str, exec_key: &str) -> Result<()>;
    /// Flush queued cancellations, then wait up to one batch deadline for
    /// worker acknowledgements. Called outside the controller state mutex.
    /// Offline peers return immediately; unresolved keys survive for Sync.
    async fn drain_cancellations(
        &self,
        _deadline: Duration,
    ) -> Result<Vec<PendingRemoteCancellation>> {
        Ok(vec![])
    }
    /// Sent after the controller's task/run/state writes have completed.
    async fn ack_finished(&self, _alias: &str, _exec_key: &str) -> Result<()> {
        Ok(())
    }
    /// Delivery is acknowledged by the link before it returns Ok.
    async fn send_msg(&self, peer: &str, message: &Message) -> Result<()>;
}

/// Installed until the peer runtime is wired by the engine owner.
pub struct NoopRemoteBridge;

#[async_trait]
impl RemoteBridge for NoopRemoteBridge {
    fn submit(&self, _request: RemoteSubmit) -> Result<RemoteExecuteHandle> {
        Err(Error::invalid_arguments(
            "Remote peer runtime is not installed",
        ))
    }
    async fn cancel(&self, _alias: &str, _exec_key: &str) -> Result<()> {
        Ok(())
    }
    async fn send_msg(&self, _peer: &str, _message: &Message) -> Result<()> {
        Err(Error::invalid_arguments(
            "Remote peer runtime is not installed",
        ))
    }
}

/// In-process worker tap, before JSONL/TUI truncation. Implementations must
/// enqueue promptly; they must not perform network I/O in this callback.
/// A collector-owned lifetime, revoked by Drop even on cancellation or panic.
/// Implementations keep discovery state separate from this live custody record.
/// This is not a lease or a capability that a controller can persist or renew.
pub trait RunSupervision: Send {}

pub trait RunEventTap: Send + Sync {
    /// Called by the local collector only while it owns the actual execution's
    /// event stream. Retain the returned guard through stream consumption, then
    /// drop it before terminal settlement (and on every early exit). Never call
    /// this from a saved RunningEntry, a PID probe or a remote event collector.
    /// Default taps supply no supervision evidence.
    fn supervise(&self, _task_id: &str, _run_id: &str) -> Option<Box<dyn RunSupervision>> {
        None
    }

    fn record(&self, task_id: &str, run_id: &str, event: &AgentEvent);
}

/// Complete startup discovery supplied before any outbound Sync. Uncertain
/// attempts keep their key active without granting an original binding.
pub enum RemoteRecovery {
    Bound(crate::store::leases::restart::ExecutionIdentity, u64),
    Uncertain { alias: String, exec_key: String },
}

/// Native continuity is separate from legacy stream discovery. Runtime persists
/// the correlated original binding before any authority-bearing lease mutation.
#[async_trait]
pub trait RemoteExecutionAuthority: Send + Sync {
    /// Capture the worker instance on the live negotiated link for this key.
    /// Call before the fenced unbound reservation commits: the matching
    /// `submit_original` is accepted only while that same controller and
    /// worker instance holds the link. A replacement worker under the same
    /// alias is refused, and the committed reservation stays held.
    fn pin_original(&self, _alias: &str, _key: &str) -> Result<()> {
        Err(Error::other("Peer execution authority unavailable"))
    }
    /// The outbound claim's pin: capture the live link for this key only if
    /// the worker instance it holds is `worker`, the declared instance the
    /// dispatch was selected under. In one atomic step this refuses, storing
    /// nothing, when no ready link holds the alias, the key already has a pin
    /// or an original, or a different instance holds the link (a replacement
    /// between selection and pin). The same instance reconnecting is the same
    /// worker. The pin it makes is never overwritten by [`Self::pin_original`].
    /// The declared instance is not authenticated.
    fn pin_selected(&self, _alias: &str, _key: &str, _worker: &str) -> Result<()> {
        Err(Error::other("Peer execution authority unavailable"))
    }
    /// Release a pin made by [`Self::pin_selected`] once a claims transaction
    /// proves that nothing was created under `(alias, key)`. Removes the pin
    /// only when it is a selected pin for `(alias, key)` held by `worker`,
    /// returning `Ok(true)`. Leaves a missing pin, a legacy `pin_original`
    /// pin, another worker's pin, a replacement worker's pin and any submitted
    /// or rehydrated original untouched, returning `Ok(false)`. Callers must
    /// never invoke this after an unknown commit or a committed creation. An
    /// implementation that does not support pin release refuses rather than
    /// succeeding silently.
    fn release_selected_pin(&self, _alias: &str, _key: &str, _worker: &str) -> Result<bool> {
        Err(Error::other("Peer execution authority unavailable"))
    }
    /// Whether this transport can carry `request` as its one native Submit,
    /// answered before the caller installs any claim or pin state. It builds
    /// the identical frame `submit_original` would enqueue and applies the
    /// same fit rule. `Err` means this request can never be queued. `Ok` says
    /// only that it fits: the enqueue still refuses for a pin, a stopped link
    /// or a repeated key. It stores nothing. An implementation that does not
    /// answer refuses; the default is not "fits".
    fn preflight_original(&self, _request: &RemoteSubmit) -> Result<()> {
        Err(Error::other("Peer execution authority unavailable"))
    }
    /// The caller commits its fenced unbound reservation before enqueueing,
    /// after a successful `pin_original` or `pin_selected` for the same key.
    /// `Ok` means the request was placed on that pinned link's queue, not that
    /// the worker received it; a native transport returns `Err` for a request
    /// it did not enqueue, never a terminal stream standing in for one. After
    /// the caller's commit an `Err` keeps the reservation held for
    /// reconciliation, and a lost acknowledgement does the same; never
    /// resubmit it.
    fn submit_original(&self, _request: RemoteSubmit) -> Result<RemoteExecuteHandle> {
        Err(Error::other("Peer execution authority unavailable"))
    }
    fn original_binding(
        &self,
        _alias: &str,
        _key: &str,
    ) -> Result<crate::store::leases::restart::ExecutionIdentity> {
        Err(Error::other("Original peer binding unavailable"))
    }
    fn rehydrate_original(
        &self,
        _binding: crate::store::leases::restart::ExecutionIdentity,
    ) -> Result<RemoteExecuteHandle> {
        Err(Error::other("Peer execution authority unavailable"))
    }
    /// Retire transport custody after the Owner's known commit or exact Closed
    /// readback. Ordinary legacy acknowledgement carries no such authority.
    fn acknowledge_closed(
        &self,
        _closure: &crate::store::leases::restart::KnownPeerClosure,
    ) -> Result<()> {
        Err(Error::other("Peer terminal acknowledgement unavailable"))
    }

    /// Obtain the exact confirmation from a correlated terminal Attach.
    /// The writer checks allocation identity. A hint carries no outcome.
    async fn observe_terminal(
        &self,
        _transition: crate::store::leases::restart::PeerTransition,
    ) -> Result<std::sync::Arc<RemoteOutcome>> {
        Err(Error::other("Peer terminal authority unavailable"))
    }

    /// Observe outside the writer; confirmation is consumed by the exact native transition.
    async fn observe(
        &self,
        _transition: crate::store::leases::restart::PeerTransition,
    ) -> Result<()> {
        Err(Error::other("Peer execution authority unavailable"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::finish::{RunOutcome, RunResult};
    use orch_domain::RunStatus;

    const STAMP: &str = "2026-12-10T00:00:00.000Z";

    fn tokens() -> TokenUsage {
        TokenUsage {
            input: 11,
            output: 22,
            reasoning: 33,
            total: 66,
            cache_read: 4,
            cache_write: 5,
        }
    }

    fn review(passed: bool) -> ReviewResult {
        ReviewResult {
            criterion: ReviewCriterion::TestPass,
            passed,
            output: "criterion output".to_string(),
        }
    }

    fn ok(tokens: Option<TokenUsage>) -> RemoteOutcome {
        RemoteOutcome::Succeeded {
            summary: "done".to_string(),
            files_changed: vec!["a.rs".to_string()],
            branch: Some("work".to_string()),
            review_results: Some(vec![review(true)]),
            tokens,
        }
    }

    fn run(
        status: RunStatus,
        error: Option<&str>,
        error_kind: Option<AdapterErrorKind>,
        tokens: Option<TokenUsage>,
    ) -> RunOutcome {
        RunOutcome {
            status,
            finished_at: STAMP.to_string(),
            error: error.map(str::to_string),
            error_kind,
            tokens,
        }
    }

    fn result(summary: &str) -> Option<RunResult> {
        Some(RunResult {
            summary: summary.to_string(),
        })
    }

    #[test]
    fn only_review_and_integration_failures_require_review() {
        let cases = [
            (ok(None), false),
            (ok(Some(tokens())), false),
            (
                RemoteOutcome::ReviewFailed {
                    summary: "s".to_string(),
                    review_results: vec![review(false)],
                },
                true,
            ),
            (
                RemoteOutcome::IntegrationFailed {
                    summary: "s".to_string(),
                    info: "conflict".to_string(),
                },
                true,
            ),
            (
                RemoteOutcome::Failed {
                    error: "e".to_string(),
                    error_kind: Some(AdapterErrorKind::Timeout),
                },
                false,
            ),
            (
                RemoteOutcome::Cancelled {
                    reason: "stop".to_string(),
                },
                false,
            ),
        ];
        for (outcome, expected) in cases {
            assert_eq!(outcome.requires_review(), expected, "{outcome:?}");
        }
    }

    #[test]
    fn finish_fields_project_every_outcome() {
        let cases = [
            (
                "succeeded with tokens",
                ok(Some(tokens())),
                run(RunStatus::Succeeded, None, None, Some(tokens())),
                result("done"),
            ),
            (
                "succeeded without tokens",
                ok(None),
                run(RunStatus::Succeeded, None, None, None),
                result("done"),
            ),
            (
                "review failed leaves a successful run",
                RemoteOutcome::ReviewFailed {
                    summary: "review summary".to_string(),
                    review_results: vec![review(false)],
                },
                run(RunStatus::Succeeded, None, None, None),
                result("review summary"),
            ),
            (
                "integration failed leaves a successful run",
                RemoteOutcome::IntegrationFailed {
                    summary: "integration summary".to_string(),
                    info: "conflict".to_string(),
                },
                run(RunStatus::Succeeded, None, None, None),
                result("integration summary"),
            ),
            (
                "failed without a kind",
                RemoteOutcome::Failed {
                    error: "boom".to_string(),
                    error_kind: None,
                },
                run(RunStatus::Failed, Some("boom"), None, None),
                None,
            ),
            (
                "cancelled carries the reason as the error",
                RemoteOutcome::Cancelled {
                    reason: "operator stop".to_string(),
                },
                run(RunStatus::Cancelled, Some("operator stop"), None, None),
                None,
            ),
        ];
        for (name, outcome, expected_run, expected_result) in cases {
            let (actual_run, actual_result) = outcome.finish_fields(STAMP.to_string());
            assert_eq!(actual_run, expected_run, "{name}: run");
            assert_eq!(actual_result, expected_result, "{name}: result");
        }
    }

    #[test]
    fn failed_projection_keeps_every_adapter_error_kind() {
        for kind in AdapterErrorKind::ALL {
            let outcome = RemoteOutcome::Failed {
                error: "boom".to_string(),
                error_kind: Some(kind),
            };
            let (actual, summary) = outcome.finish_fields(STAMP.to_string());
            assert_eq!(
                actual,
                run(RunStatus::Failed, Some("boom"), Some(kind), None),
                "{kind:?}"
            );
            assert_eq!(summary, None, "{kind:?}");
        }
    }

    #[test]
    fn finish_timestamp_is_passed_through_for_every_outcome() {
        let outcomes = [
            ok(None),
            RemoteOutcome::ReviewFailed {
                summary: "s".to_string(),
                review_results: vec![],
            },
            RemoteOutcome::IntegrationFailed {
                summary: "s".to_string(),
                info: "i".to_string(),
            },
            RemoteOutcome::Failed {
                error: "e".to_string(),
                error_kind: None,
            },
            RemoteOutcome::Cancelled {
                reason: "r".to_string(),
            },
        ];
        for outcome in outcomes {
            let (actual, _) = outcome.finish_fields("custom-stamp".to_string());
            assert_eq!(actual.finished_at, "custom-stamp", "{outcome:?}");
        }
    }

    #[test]
    fn tokens_are_only_projected_from_a_succeeded_outcome() {
        // ReviewFailed and IntegrationFailed carry no tokens field; the other
        // outcomes never invent any.
        let outcomes = [
            RemoteOutcome::ReviewFailed {
                summary: "s".to_string(),
                review_results: vec![],
            },
            RemoteOutcome::IntegrationFailed {
                summary: "s".to_string(),
                info: "i".to_string(),
            },
            RemoteOutcome::Failed {
                error: "e".to_string(),
                error_kind: None,
            },
            RemoteOutcome::Cancelled {
                reason: "r".to_string(),
            },
        ];
        for outcome in outcomes {
            assert_eq!(outcome.finish_fields(STAMP.to_string()).0.tokens, None);
        }
        assert_eq!(
            ok(Some(tokens())).finish_fields(STAMP.to_string()).0.tokens,
            Some(tokens())
        );
    }

    #[test]
    fn only_review_and_integration_failures_leave_a_successful_run_with_review() {
        // The pair of projections must agree: an outcome that requires review is
        // exactly a non-succeeded reply whose ordinary run is still Succeeded.
        let outcomes = [
            ok(None),
            RemoteOutcome::ReviewFailed {
                summary: "s".to_string(),
                review_results: vec![review(false)],
            },
            RemoteOutcome::IntegrationFailed {
                summary: "s".to_string(),
                info: "i".to_string(),
            },
            RemoteOutcome::Failed {
                error: "e".to_string(),
                error_kind: None,
            },
            RemoteOutcome::Cancelled {
                reason: "r".to_string(),
            },
        ];
        for outcome in outcomes {
            let (actual, _) = outcome.finish_fields(STAMP.to_string());
            let plain_success = matches!(outcome, RemoteOutcome::Succeeded { .. });
            assert_eq!(
                outcome.requires_review(),
                actual.status == RunStatus::Succeeded && !plain_success,
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn default_release_selected_pin_fails_closed() {
        struct Unwired;
        #[async_trait]
        impl RemoteExecutionAuthority for Unwired {}
        assert!(
            Unwired
                .release_selected_pin("w1", "run_a", "worker-a")
                .is_err(),
            "an unimplemented pin release must fail closed, not succeed as a silent no-op"
        );
    }
}
