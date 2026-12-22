//! Daemon-owned writes settle before releasing the writer's lanes.
use super::*;

#[cfg(test)]
mod tests;

use crate::sqlite::{WriteAccounting, WriteOutcome};
use futures::FutureExt;
use orch_core::store::CommitEvidence;
use std::panic::AssertUnwindSafe;

// The final read after a writer failure includes snapshot admission and evidence.
const FINAL_EVIDENCE_BOUND: Duration = Duration::from_secs(2);
const FAILURE_POLL: Duration = Duration::from_millis(50);

/// How an unknown COMMIT is read back: the port's `CommitEvidence`, or for the
/// adapter's own work, rows that the port does not show.
#[async_trait]
pub(super) trait Evidence: Send + Sync + 'static {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool>;
}
#[async_trait]
impl Evidence for Arc<dyn CommitEvidence> {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        self.as_ref().committed(snapshot).await
    }
}

impl SqliteStorage {
    pub(super) async fn daemon_write(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<WriteAccounting>) {
        let storage = self.clone();
        // Dropping this wait loses only its answer. The adapter operation keeps
        // its retained token until settlement or shutdown, never the caller.
        let operation =
            tokio::spawn(
                async move { storage.daemon_operation(caller, lane, work, evidence).await },
            );
        #[cfg(test)]
        if let Some(probe) = &self.owner.shared.daemon_operation_probe {
            probe(operation.abort_handle());
        }
        match operation.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => (Err(backend("storage_unavailable")), None),
        }
    }

    async fn daemon_operation(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<WriteAccounting>) {
        let mut accounting = None;
        let mut guard = SettlementGuard {
            write: self.retained_write(caller.clone(), lane, None),
            shared: self.owner.shared.clone(),
            armed: true,
        };
        let answer = AssertUnwindSafe(self.run_daemon_operation(
            &mut guard.write,
            &caller,
            work,
            evidence.as_ref(),
            &mut accounting,
        ))
        .catch_unwind()
        .await;
        let result = match answer {
            Ok(result) => {
                if guard.write.receipt_pending() {
                    guard.fail();
                    Err(backend("storage_unavailable"))
                } else {
                    guard.armed = false;
                    result
                }
            }
            Err(payload)
                if !guard.write.receipt_pending()
                    && !guard.write.episode.commit_attempted()
                    && guard.write.episode.snapshot().0 == WriteOutcome::RolledBack =>
            {
                // receive resumed the caller's panic after a confirmed rollback.
                guard.armed = false;
                std::panic::resume_unwind(payload)
            }
            Err(_) => {
                guard.fail();
                Err(backend("storage_unavailable"))
            }
        };
        (result, accounting)
    }

    async fn run_daemon_operation(
        &self,
        write: &mut RetainedWrite,
        caller: &Caller,
        work: UnitWork,
        evidence: &dyn Evidence,
        accounting: &mut Option<WriteAccounting>,
    ) -> store::Result<()> {
        let attempt = write.attempt_unit(work).await?;
        *accounting = Some(attempt.accounting);
        if attempt.result.is_ok() {
            assert_eq!(attempt.outcome, WriteOutcome::Committed);
        }
        if attempt.outcome != WriteOutcome::Unknown {
            return attempt.result;
        }
        // A pre-existing matching row cannot prove this attempt committed if
        // the executor never attempted COMMIT (the generic retained API lacks
        // this guard). It is then a known noncommit, without asking evidence.
        if !write.episode.commit_attempted() {
            write.record_reconciled(false)?;
            return attempt.result;
        }
        let mut delay = Duration::from_millis(50);
        loop {
            if self.owner.shared.stopping.load(Ordering::SeqCst) {
                return Err(backend("SQLite writer closed"));
            }
            if self.owner.shared.state.failure().is_some() {
                return self.final_evidence(caller, evidence, write).await;
            }
            let ask = self.ask_evidence(caller, evidence);
            let answer = tokio::select! {
                biased;
                _ = self.interrupted(true) => continue,
                answer = ask => answer,
            };
            match answer {
                Ok(committed) => {
                    write.record_reconciled(committed)?;
                    return if committed {
                        Ok(())
                    } else {
                        Err(backend("daemon write did not commit"))
                    };
                }
                Err(_) => {
                    tokio::select! {
                        biased;
                        _ = self.interrupted(true) => {},
                        _ = tokio::time::sleep(delay) => {},
                    }
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    async fn ask_evidence(&self, caller: &Caller, evidence: &dyn Evidence) -> store::Result<bool> {
        #[cfg(test)]
        if let Some(probe) = &self.owner.shared.daemon_ask_probe {
            probe();
        }
        let snapshot = self.snapshot(caller.clone()).await?;
        evidence.committed(&snapshot).await
    }

    async fn interrupted(&self, include_failure: bool) {
        loop {
            if self.owner.shared.stopping.load(Ordering::SeqCst)
                || (include_failure && self.owner.shared.state.failure().is_some())
            {
                return;
            }
            tokio::time::sleep(FAILURE_POLL).await;
        }
    }

    async fn final_evidence(
        &self,
        caller: &Caller,
        evidence: &dyn Evidence,
        write: &mut RetainedWrite,
    ) -> store::Result<()> {
        let answer = tokio::select! {
            biased;
            _ = self.interrupted(false) => None,
            answer = tokio::time::timeout(FINAL_EVIDENCE_BOUND, self.ask_evidence(caller, evidence)) => answer.ok(),
        };
        if matches!(answer, Some(Ok(true))) {
            write.record_reconciled(true)?;
            Ok(())
        } else {
            Err(backend("storage_unavailable"))
        }
    }
}

// Own the token so cancellation runs this guard before the token can retire its
// registration. A completed callback panic has no pending receipt or unknown
// outcome; it follows the ordinary rollback path instead.
struct SettlementGuard {
    write: RetainedWrite,
    shared: Arc<Shared>,
    armed: bool,
}
impl SettlementGuard {
    fn fail(&mut self) {
        self.write.episode.settlement_failed();
        self.armed = false;
    }
}
impl Drop for SettlementGuard {
    fn drop(&mut self) {
        if self.armed
            && !self.shared.stopping.load(Ordering::SeqCst)
            && (self.write.receipt_pending()
                || self.write.episode.snapshot().0 == WriteOutcome::Unknown)
        {
            self.fail();
        }
    }
}
