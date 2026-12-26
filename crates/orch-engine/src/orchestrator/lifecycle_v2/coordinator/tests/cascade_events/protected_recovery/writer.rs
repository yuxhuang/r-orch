//! The fixture's finish writer: real units, with the faults a test switches on.

use orch_core::{
    RunUsage,
    store::{
        Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, Page, PageRequest, ReadSnapshot,
        Record, Result, Revision, Storage, StoreError, UnitOfWork, WriteWork,
        attention::DiagnosticClass,
        attention::{
            Attention, AttentionCursor, AttentionFacts, AttentionFilter, AttentionPage,
            AttentionWrite, ResolutionReason,
        },
        events::{AppendResult, EventWrite, PruneResult, SequencedEvent},
        expiry::ExpiryWrite,
        finish::{FinishOutcome, ProjectTotals, RunFinish, RunResult},
        intents::{self, Intent, IntentPayload, IntentWrite},
        leases::{ClaimOutcome, ClaimedRunOutcome, Lease, LeaseWrite, NewLease},
        request_keys::{KeyCheck, RequestKeyWrite, RequestScope},
        retries::{Retry, RetryCursor, RetryPage, RetryWrite},
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

/// What the writer answers differently from the store, and what it was asked.
#[derive(Default)]
pub(super) struct Faults {
    /// A dependent whose cascade write is permanently refused.
    refused_dependent: Mutex<Option<String>>,
    /// Runs whose finish gets a transient writer failure.
    transient: Mutex<BTreeSet<String>>,
    /// Finish submissions per run, counted inside the unit.
    submitted: Mutex<BTreeMap<String, usize>>,
}

impl Faults {
    pub(super) fn refuse_dependent(&self, task: &str) {
        *self.refused_dependent.lock().unwrap() = Some(task.to_owned());
    }

    pub(super) fn fail_finish(&self, run: &str) {
        self.transient.lock().unwrap().insert(run.to_owned());
    }

    pub(super) fn repair_finish(&self, run: &str) {
        self.transient.lock().unwrap().remove(run);
    }

    pub(super) fn submitted(&self, run: &str) -> usize {
        self.submitted
            .lock()
            .unwrap()
            .get(run)
            .copied()
            .unwrap_or_default()
    }
}

pub(super) struct FaultWriter {
    inner: Arc<dyn Storage>,
    faults: Arc<Faults>,
}

impl FaultWriter {
    pub(super) fn new(inner: Arc<dyn Storage>, faults: Arc<Faults>) -> Arc<Self> {
        Arc::new(Self { inner, faults })
    }
}

#[async_trait::async_trait]
impl Storage for FaultWriter {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        let faults = self.faults.clone();
        self.inner
            .write_daemon_owned(
                caller,
                lane,
                Box::new(move |unit| work(&mut FaultUnit { unit, faults })),
                evidence,
            )
            .await
    }
}

struct FaultUnit<'a> {
    unit: &'a mut dyn UnitOfWork,
    faults: Arc<Faults>,
}

impl UnitOfWork for FaultUnit<'_> {
    fn caller(&self) -> &Caller {
        self.unit.caller()
    }
    fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        self.unit.get(kind, id)
    }
    fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.unit.list(filter, page)
    }
    fn create(&mut self, entity: Entity) -> Result<Record> {
        self.unit.create(entity)
    }
    fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record> {
        if self.faults.refused_dependent.lock().unwrap().as_deref() == Some(entity.id()) {
            return Err(StoreError::InvalidFinish(
                "synthetic dependent refusal".into(),
            ));
        }
        self.unit.update(entity, expected)
    }
    fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<()> {
        self.unit.delete(kind, id, expected)
    }
    fn move_to_end(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record> {
        self.unit.move_to_end(kind, id, expected)
    }
}
impl orch_core::store::finish::FinishWrite for FaultUnit<'_> {
    fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> Result<FinishOutcome> {
        *self
            .faults
            .submitted
            .lock()
            .unwrap()
            .entry(finish.run.clone())
            .or_default() += 1;
        if self.faults.transient.lock().unwrap().contains(&finish.run) {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic transient writer failure",
            )));
        }
        self.unit.finish_run(finish, now_ms)
    }
    fn get_run_usage(&self, run: &str) -> Result<Option<RunUsage>> {
        self.unit.get_run_usage(run)
    }
    fn get_run_result(&self, run: &str) -> Result<Option<RunResult>> {
        self.unit.get_run_result(run)
    }
    fn get_totals(&self) -> Result<ProjectTotals> {
        self.unit.get_totals()
    }
}
impl AttentionWrite for FaultUnit<'_> {
    fn get_attention(&self, id: u64) -> Result<Option<Attention>> {
        self.unit.get_attention(id)
    }
    fn attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.unit.attention_page(filter, after, limit)
    }
    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> Result<Attention> {
        self.unit.open_attention(facts, at)
    }
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention> {
        self.unit.ack_attention(id, expected, at)
    }
    fn resolve_attention(
        &mut self,
        id: u64,
        expected: Revision,
        reason: ResolutionReason,
        at: i64,
    ) -> Result<Attention> {
        self.unit.resolve_attention(id, expected, reason, at)
    }
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize> {
        self.unit.expire_attention(cutoff, limit)
    }
}
impl EventWrite for FaultUnit<'_> {
    fn append_events(
        &mut self,
        run: &str,
        lineage: &str,
        epoch: u64,
        batch: &[SequencedEvent],
    ) -> Result<AppendResult> {
        self.unit.append_events(run, lineage, epoch, batch)
    }
    fn record_event_gap(&mut self, run: &str, after_seq: u64, dropped: u64) -> Result<()> {
        self.unit.record_event_gap(run, after_seq, dropped)
    }
    fn prune_events(&mut self, run: &str, max_rows: usize) -> Result<PruneResult> {
        self.unit.prune_events(run, max_rows)
    }
}
impl ExpiryWrite for FaultUnit<'_> {}
impl IntentWrite for FaultUnit<'_> {
    fn add_intent(&mut self, payload: &IntentPayload, now_ms: i64) -> Result<Intent> {
        self.unit.add_intent(payload, now_ms)
    }
    fn finish_intent(&mut self, id: u64, now_ms: i64) -> Result<intents::FinishOutcome> {
        self.unit.finish_intent(id, now_ms)
    }
    fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
        self.unit.delete_finished_intents(now_ms, max_rows)
    }
    fn get_intent(&self, id: u64) -> Result<Option<Intent>> {
        self.unit.get_intent(id)
    }
    fn list_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>> {
        self.unit.list_pending_intents(after, limit)
    }
}
impl LeaseWrite for FaultUnit<'_> {
    fn allocate_claimed_run(
        &mut self,
        run: orch_domain::Run,
        now_ms: i64,
    ) -> Result<ClaimedRunOutcome> {
        self.unit.allocate_claimed_run(run, now_ms)
    }
    fn claim_lease(&mut self, new: &NewLease, now_ms: i64) -> Result<ClaimOutcome> {
        self.unit.claim_lease(new, now_ms)
    }
    fn renew_lease(&mut self, task: &str, lineage: &str, epoch: u64, now_ms: i64) -> Result<Lease> {
        self.unit.renew_lease(task, lineage, epoch, now_ms)
    }
    fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> Result<Lease> {
        self.unit.release_lease(task, lineage, epoch)
    }
    fn get_lease(&self, task: &str) -> Result<Option<Lease>> {
        self.unit.get_lease(task)
    }
    fn get_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
        self.unit.get_agent_lease(agent)
    }
    fn list_leases(&self) -> Result<Vec<Lease>> {
        self.unit.list_leases()
    }
}
impl RequestKeyWrite for FaultUnit<'_> {
    fn check_request_key(
        &self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        now_ms: i64,
    ) -> Result<KeyCheck> {
        self.unit.check_request_key(scope, op, req_sha256, now_ms)
    }
    fn store_request_key(
        &mut self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        result: &str,
        now_ms: i64,
    ) -> Result<()> {
        self.unit
            .store_request_key(scope, op, req_sha256, result, now_ms)
    }
    fn delete_expired_request_keys(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
        self.unit.delete_expired_request_keys(now_ms, max_rows)
    }
}
impl RetryWrite for FaultUnit<'_> {
    fn put_retry(&mut self, retry: &Retry) -> Result<()> {
        self.unit.put_retry(retry)
    }
    fn delete_retry(&mut self, task: &str) -> Result<bool> {
        self.unit.delete_retry(task)
    }
    fn get_retry(&self, task: &str) -> Result<Option<Retry>> {
        self.unit.get_retry(task)
    }
    fn retry_point(&self, task: &str) -> Result<Option<(i64, Option<DiagnosticClass>)>> {
        self.unit.retry_point(task)
    }
    fn due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
        self.unit.due_retries(now_ms, limit)
    }
    fn list_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage> {
        self.unit.list_retries(after, limit)
    }
}
