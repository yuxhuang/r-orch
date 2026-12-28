use std::{future::Future, sync::Arc};

use async_trait::async_trait;
use futures::FutureExt;
use orch_core::{
    RunUsage,
    store::{
        Caller, CommitEvidence, EntityKind, Filter, Lane, Page, PageRequest, ReadSnapshot, Record,
        Result, Storage, WriteWork,
        attention::{Attention, AttentionCursor, AttentionFilter, AttentionPage, AttentionRead},
        events::{EventGap, EventRead, SequencedEvent},
        expiry::{ExpiryJob, ExpiryRead},
        finish::{FinishRead, ProjectTotals, RunResult},
        intents::{Intent, IntentRead},
        leases::{
            Lease, LeaseRead,
            restart::{PeerDiscovery, PeerReservationRecord},
        },
        outbound::OutboundIdentityMatch,
        retries::{
            Retry, RetryCursor, RetryPage, RetryRead,
            stream::{self, RetryTextPage, RetryTextRead, RetryTextSink},
        },
    },
};
use orch_domain::Message;
use tokio_util::sync::CancellationToken;

use super::{Fenced, Handover};
use crate::maintenance::{
    driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample},
    timer::Job,
};

/// Attention reads both the current item and the scheduler inputs. Keep their
/// transaction and caller, but hand over each read separately.
pub(super) struct AttentionReads(Fenced<dyn Storage>);

impl AttentionReads {
    pub(super) fn new(port: Arc<dyn Storage>, handover: &Handover) -> Self {
        Self(Fenced::new(port, handover))
    }
}

#[async_trait]
impl Storage for AttentionReads {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        let snapshot = self.0.read(caller).await?;
        Ok(Box::new(Snapshot {
            inner: snapshot.into(),
            handover: self.0.handover.clone(),
        }))
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.0.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.0
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

struct Snapshot {
    inner: Arc<dyn ReadSnapshot>,
    handover: Handover,
}

impl Snapshot {
    async fn submit<T, F>(&self, read: impl FnOnce(Arc<dyn ReadSnapshot>) -> F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        self.handover.admit(read(self.inner.clone()).boxed()).await
    }
}

#[async_trait]
impl ReadSnapshot for Snapshot {
    fn caller(&self) -> &Caller {
        self.inner.caller()
    }

    async fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        let id = id.to_owned();
        self.submit(move |snapshot| async move { snapshot.get(kind, &id).await })
            .await
    }

    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        let filter = filter.clone();
        let page = page.clone();
        self.submit(move |snapshot| async move { snapshot.list(&filter, &page).await })
            .await
    }

    async fn outbound_identity(&self, message: &Message) -> Result<OutboundIdentityMatch> {
        let message = message.clone();
        self.submit(move |snapshot| async move { snapshot.outbound_identity(&message).await })
            .await
    }
}

#[async_trait]
impl AttentionRead for Snapshot {
    async fn read_attention(&self, id: u64) -> Result<Option<Attention>> {
        self.submit(move |snapshot| async move { snapshot.read_attention(id).await })
            .await
    }

    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        let after = after.cloned();
        self.submit(move |snapshot| async move {
            snapshot
                .read_attention_page(filter, after.as_ref(), limit)
                .await
        })
        .await
    }
}

#[async_trait]
impl LeaseRead for Snapshot {
    async fn read_lease(&self, task: &str) -> Result<Option<Lease>> {
        let task = task.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_lease(&task).await })
            .await
    }

    async fn read_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
        let agent = agent.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_agent_lease(&agent).await })
            .await
    }

    async fn read_leases(&self) -> Result<Vec<Lease>> {
        self.submit(|snapshot| async move { snapshot.read_leases().await })
            .await
    }

    async fn read_lease_page(&self, after: Option<&str>, limit: usize) -> Result<Vec<Lease>> {
        let after = after.map(str::to_owned);
        self.submit(move |snapshot| async move {
            snapshot.read_lease_page(after.as_deref(), limit).await
        })
        .await
    }

    async fn read_peer_reservation(
        &self,
        alias: &str,
        execution_key: &str,
    ) -> Result<Option<PeerReservationRecord>> {
        let alias = alias.to_owned();
        let execution_key = execution_key.to_owned();
        self.submit(move |snapshot| async move {
            snapshot.read_peer_reservation(&alias, &execution_key).await
        })
        .await
    }

    async fn read_peer_discovery(&self) -> Result<Vec<PeerDiscovery>> {
        self.submit(|snapshot| async move { snapshot.read_peer_discovery().await })
            .await
    }
}

#[async_trait]
impl RetryRead for Snapshot {
    async fn read_retry(&self, task: &str) -> Result<Option<Retry>> {
        let task = task.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_retry(&task).await })
            .await
    }

    async fn read_due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
        self.submit(move |snapshot| async move { snapshot.read_due_retries(now_ms, limit).await })
            .await
    }

    async fn read_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage> {
        let after = after.cloned();
        self.submit(
            move |snapshot| async move { snapshot.read_retries(after.as_ref(), limit).await },
        )
        .await
    }
}

#[async_trait]
impl RetryTextRead for Snapshot {
    async fn read_retry_text(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
        sink: Box<dyn RetryTextSink>,
        cancellation: CancellationToken,
    ) -> stream::Result<RetryTextPage> {
        let after = after.cloned();
        self.submit(move |snapshot| async move {
            Ok(snapshot
                .read_retry_text(after.as_ref(), limit, sink, cancellation)
                .await)
        })
        .await?
    }
}

#[async_trait]
impl FinishRead for Snapshot {
    async fn read_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
        let run = run.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_run_usage(&run).await })
            .await
    }

    async fn read_run_result(&self, run: &str) -> Result<Option<RunResult>> {
        let run = run.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_run_result(&run).await })
            .await
    }

    async fn read_totals(&self) -> Result<ProjectTotals> {
        self.submit(|snapshot| async move { snapshot.read_totals().await })
            .await
    }
}

#[async_trait]
impl EventRead for Snapshot {
    async fn read_events(
        &self,
        run: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<SequencedEvent>> {
        let run = run.to_owned();
        self.submit(
            move |snapshot| async move { snapshot.read_events(&run, after_seq, limit).await },
        )
        .await
    }

    async fn read_events_tail(&self, run: &str, count: usize) -> Result<Vec<SequencedEvent>> {
        let run = run.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_events_tail(&run, count).await })
            .await
    }

    async fn read_event_gaps(&self, run: &str) -> Result<Vec<EventGap>> {
        let run = run.to_owned();
        self.submit(move |snapshot| async move { snapshot.read_event_gaps(&run).await })
            .await
    }
}

#[async_trait]
impl ExpiryRead for Snapshot {
    async fn read_expiry_job(&self) -> Result<Option<ExpiryJob>> {
        self.submit(|snapshot| async move { snapshot.read_expiry_job().await })
            .await
    }
}

#[async_trait]
impl IntentRead for Snapshot {
    async fn read_intent(&self, id: u64) -> Result<Option<Intent>> {
        self.submit(move |snapshot| async move { snapshot.read_intent(id).await })
            .await
    }

    async fn read_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>> {
        self.submit(
            move |snapshot| async move { snapshot.read_pending_intents(after, limit).await },
        )
        .await
    }
}

/// A sample timeout can drop its waiter after a read was admitted. Keep that
/// read in the same pass until it returns, including when the pass failed.
pub(super) struct SettledAttention<'a> {
    pub(super) jobs: &'a dyn Jobs,
    pub(super) handover: &'a Handover,
    /// Told when a poll of the pass's wait for its reads does not finish.
    #[cfg(test)]
    pub(super) pending: &'a tokio::sync::Notify,
}

#[async_trait]
impl Jobs for SettledAttention<'_> {
    async fn run(&self, job: Job) -> std::result::Result<Ran, JobError> {
        let result = self.jobs.run(job).await;
        if job == Job::EvaluateAttention {
            let settled = self.handover.settled();
            #[cfg(test)]
            let settled = super::noting_pending(settled, self.pending);
            settled.await;
        }
        result
    }

    async fn look(&self) -> std::result::Result<WalSample, JobError> {
        self.jobs.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> std::result::Result<i64, JobError> {
        self.jobs.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> Result<()> {
        self.jobs.save_due(job, due_at).await
    }
}
