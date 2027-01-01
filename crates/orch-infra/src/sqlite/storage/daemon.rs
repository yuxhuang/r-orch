//! Daemon-owned writes settle before releasing the writer's lanes.
use super::prune::PruneLease;
use super::*;

#[cfg(test)]
mod tests;

use crate::sqlite::{RetryCode, WriteAccounting, WriteOutcome};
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

/// What one daemon write proved, kept apart from its public answer.
#[derive(Debug, Clone, Copy)]
pub(super) struct Settlement {
    pub accounting: WriteAccounting,
    /// The executor's own outcome of the attempt, before any read-back.
    pub attempted: WriteOutcome,
    pub retry_code: Option<RetryCode>,
    pub commit_attempted: bool,
    /// The outcome after reconciliation. `Unknown` while nothing settled it.
    pub settled: WriteOutcome,
}

fn accounted(
    (result, settlement): (store::Result<()>, Option<Settlement>),
) -> (store::Result<()>, Option<WriteAccounting>) {
    (result, settlement.map(|settlement| settlement.accounting))
}

#[derive(Clone, Copy)]
struct CommitPolicy {
    sync: bool,
    retry_busy: bool,
}

impl CommitPolicy {
    const ORDINARY: Self = Self {
        sync: false,
        retry_busy: true,
    };
    const SYNCED: Self = Self {
        sync: true,
        retry_busy: true,
    };
    const SYNCED_ONCE: Self = Self {
        sync: true,
        retry_busy: false,
    };
}

#[cfg(any(test, feature = "test-support"))]
tokio::task_local! {
    /// Drops the receipt of a successful synced write.
    static LOSE_SETTLEMENT: ();
}

impl SqliteStorage {
    /// Run `write` so that a synced write in it commits and gets no receipt,
    /// for a test of what a caller does then.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn losing_settlement<F: std::future::Future>(write: F) -> F::Output {
        LOSE_SETTLEMENT.scope((), write).await
    }

    /// `write_daemon_owned` with a COMMIT that syncs the log. `Ok` only when
    /// this attempt's own synced COMMIT is proven. A row read back, an unknown
    /// outcome and a missing receipt are errors, though the unit may be stored.
    pub async fn write_daemon_owned_synced(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: store::WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        let work = Box::new(move |unit: &mut Unit<'_, '_>| work(unit));
        let (result, settlement) = self
            .daemon_write_settled(caller, lane, work, Arc::new(evidence))
            .await;
        result?;
        #[cfg(any(test, feature = "test-support"))]
        let settlement = settlement.filter(|_| LOSE_SETTLEMENT.try_with(|_| ()).is_err());
        match settlement {
            Some(settlement)
                if settlement.commit_attempted
                    && settlement.attempted == WriteOutcome::Committed =>
            {
                Ok(())
            }
            _ => Err(backend("the write is not proven durable")),
        }
    }

    pub(super) async fn daemon_write(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<WriteAccounting>) {
        accounted(
            self.spawn_daemon_write(caller, lane, work, evidence, CommitPolicy::ORDINARY, None)
                .await,
        )
    }

    /// `daemon_write`, with a COMMIT that syncs the log whatever `synchronous`
    /// is configured.
    pub(super) async fn daemon_write_synced(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<WriteAccounting>) {
        accounted(
            self.daemon_write_settled(caller, lane, work, evidence)
                .await,
        )
    }

    /// `daemon_write_synced`, answering what was proven. No `Settlement` means
    /// that no receipt of the attempt arrived: the unit may still be queued.
    pub(super) async fn daemon_write_settled(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<Settlement>) {
        self.spawn_daemon_write(caller, lane, work, evidence, CommitPolicy::SYNCED, None)
            .await
    }

    /// `daemon_write_settled`, refusing a retryable `SQLITE_BUSY` on `COMMIT`
    /// instead of waiting and retrying with a stale pre-commit observation.
    pub(super) async fn daemon_write_settled_once(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<Settlement>) {
        self.spawn_daemon_write(
            caller,
            lane,
            work,
            evidence,
            CommitPolicy::SYNCED_ONCE,
            None,
        )
        .await
    }

    pub(super) async fn daemon_prune_batch(
        &self,
        caller: Caller,
        pass: Arc<PruneLease>,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
    ) -> (store::Result<()>, Option<WriteAccounting>) {
        let lane = store::Lane::Maintenance;
        accounted(
            self.spawn_daemon_write(
                caller,
                lane,
                work,
                evidence,
                CommitPolicy::ORDINARY,
                Some(pass),
            )
            .await,
        )
    }

    async fn spawn_daemon_write(
        &self,
        caller: Caller,
        lane: store::Lane,
        work: UnitWork,
        evidence: Arc<dyn Evidence>,
        commit: CommitPolicy,
        prune: Option<Arc<PruneLease>>,
    ) -> (store::Result<()>, Option<Settlement>) {
        let storage = self.clone();
        // Dropping the wait loses only the answer. The child keeps the
        // retained token and, for prune, the pass registration.
        let operation = tokio::spawn(async move {
            storage
                .daemon_operation(caller, lane, work, evidence, commit, prune)
                .await
        });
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
        commit: CommitPolicy,
        prune: Option<Arc<PruneLease>>,
    ) -> (store::Result<()>, Option<Settlement>) {
        let mut attempted = None;
        let mut guard = SettlementGuard {
            write: self.retained_write(caller.clone(), lane, None),
            shared: self.owner.shared.clone(),
            prune,
            armed: true,
        };
        guard.write.episode.sync_commit = commit.sync;
        guard.write.episode.no_commit_retry = !commit.retry_busy;
        let answer = AssertUnwindSafe(self.run_daemon_operation(
            &mut guard.write,
            &caller,
            work,
            evidence.as_ref(),
            &mut attempted,
            guard.prune.as_deref(),
        ))
        .catch_unwind()
        .await;
        let result = match answer {
            Ok(result) => {
                if guard.write.receipt_pending()
                    || (guard.prune.is_some()
                        && guard.write.episode.snapshot().0 == WriteOutcome::Unknown)
                {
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
        let settlement = attempted.map(|(accounting, attempted, retry_code)| Settlement {
            accounting,
            attempted,
            retry_code,
            commit_attempted: guard.write.episode.commit_attempted(),
            settled: guard.write.episode.snapshot().0,
        });
        (result, settlement)
    }

    async fn run_daemon_operation(
        &self,
        write: &mut RetainedWrite,
        caller: &Caller,
        work: UnitWork,
        evidence: &dyn Evidence,
        attempted: &mut Option<(WriteAccounting, WriteOutcome, Option<RetryCode>)>,
        prune: Option<&PruneLease>,
    ) -> store::Result<()> {
        let attempt = write.attempt_with_prune_lease(work, prune).await?;
        *attempted = Some((attempt.accounting, attempt.outcome, attempt.retry_code));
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
    prune: Option<Arc<PruneLease>>,
    armed: bool,
}
impl SettlementGuard {
    fn fail(&mut self) {
        self.write.episode.settlement_failed();
        if let Some(prune) = &self.prune {
            prune.settlement_failed();
        }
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
