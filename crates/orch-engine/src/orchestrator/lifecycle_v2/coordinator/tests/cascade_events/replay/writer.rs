//! Inject a permanent refusal at the second dependent write inside a real unit.

use super::{LEAF, MIDDLE, Observation, ROOT, SECOND, SettlementTrace};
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
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Action {
    Finish,
    Gap,
    Dependent(&'static str),
    RunEvidence,
}

pub(super) struct RefusingWriter {
    inner: Arc<dyn Storage>,
    refuse: AtomicBool,
    trace: Arc<Mutex<Vec<Vec<Action>>>>,
    settlement: SettlementTrace,
    root: &'static str,
    dependents: [&'static str; 3],
    #[cfg(target_os = "linux")]
    capture: Option<Arc<super::imported::FinishBaseline>>,
}

impl RefusingWriter {
    pub(super) fn new(inner: Arc<dyn Storage>, settlement: SettlementTrace) -> Arc<Self> {
        Arc::new(Self {
            inner,
            refuse: AtomicBool::new(true),
            trace: Arc::default(),
            settlement,
            root: ROOT,
            dependents: [MIDDLE, SECOND, LEAF],
            #[cfg(target_os = "linux")]
            capture: None,
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn imported(
        inner: Arc<dyn Storage>,
        settlement: SettlementTrace,
        refuse: bool,
        capture: Arc<super::imported::FinishBaseline>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            refuse: AtomicBool::new(refuse),
            trace: Arc::default(),
            settlement,
            root: super::imported::ROOT,
            dependents: super::imported::DEPENDENTS,
            capture: Some(capture),
        })
    }

    pub(super) fn repair(&self) {
        self.refuse.store(false, Ordering::SeqCst);
    }

    pub(super) fn take_trace(&self) -> Vec<Vec<Action>> {
        std::mem::take(&mut *self.trace.lock().unwrap())
    }
}

#[async_trait::async_trait]
impl Storage for RefusingWriter {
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
        // Observe the finish lane only after the fixture has bound its
        // imported run. Claims and held-launch publication use the real unit,
        // including native restart-binding methods the finish never calls.
        #[cfg(target_os = "linux")]
        if self
            .capture
            .as_ref()
            .is_some_and(|capture| !capture.armed() || lane != Lane::Entities)
        {
            return self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
        }
        let refuse = self.refuse.load(Ordering::SeqCst);
        let trace = self.trace.clone();
        let observed_finish = Arc::new(AtomicBool::new(false));
        let finished_in_work = observed_finish.clone();
        let root = self.root;
        let dependents = self.dependents;
        #[cfg(target_os = "linux")]
        let pre_submission = match &self.capture {
            Some(capture) if refuse && lane == Lane::Entities => {
                capture.read_committed(self.inner.as_ref(), &caller).await
            }
            _ => None,
        };
        #[cfg(target_os = "linux")]
        let capture = self.capture.clone();
        #[cfg(target_os = "linux")]
        let validation = pre_submission.as_ref().map(|_| {
            (
                self.inner.clone(),
                caller.clone(),
                tokio::runtime::Handle::current(),
            )
        });
        let result = self
            .inner
            .write_daemon_owned(
                caller,
                lane,
                Box::new(move |unit| {
                    // This SQLite callback runs on the dedicated writer thread.
                    // While it holds the write transaction, a WAL reader sees
                    // the committed baseline that the unit is about to modify.
                    #[cfg(target_os = "linux")]
                    if let (Some(capture), Some(before), Some((storage, caller, runtime))) =
                        (&capture, &pre_submission, validation)
                    {
                        let at_entry = runtime.block_on(async {
                            tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                capture.read_committed(storage.as_ref(), &caller),
                            )
                            .await
                        });
                        if !matches!(at_entry, Ok(Some(ref current)) if current == before) {
                            return Err(StoreError::InvalidFinish(
                                "synthetic pre-submission baseline changed at writer entry".into(),
                            ));
                        }
                    }
                    let mut observed = ObservedUnit {
                        unit,
                        refuse,
                        root,
                        dependents,
                        finished_run: None,
                        trace: RefCell::default(),
                    };
                    let result = work(&mut observed);
                    finished_in_work.store(
                        observed.finished_run.is_some() && result.is_ok(),
                        Ordering::SeqCst,
                    );
                    #[cfg(target_os = "linux")]
                    if let (Some(capture), Some(before)) = (&capture, pre_submission)
                        && observed.finished_run.as_deref() == Some(capture.run())
                    {
                        capture.record(before);
                    }
                    trace.lock().unwrap().push(observed.trace.into_inner());
                    result
                }),
                evidence,
            )
            .await;
        if !refuse && result.is_ok() && observed_finish.load(Ordering::SeqCst) {
            self.settlement
                .lock()
                .unwrap()
                .push(Observation::CommitReturned);
        }
        result
    }
}

struct ObservedUnit<'a> {
    unit: &'a mut dyn UnitOfWork,
    refuse: bool,
    root: &'static str,
    dependents: [&'static str; 3],
    finished_run: Option<String>,
    trace: RefCell<Vec<Action>>,
}

impl UnitOfWork for ObservedUnit<'_> {
    fn caller(&self) -> &Caller {
        self.unit.caller()
    }
    fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        if kind == EntityKind::Run && self.finished_run.as_deref() == Some(id) {
            self.trace.borrow_mut().push(Action::RunEvidence);
        }
        self.unit.get(kind, id)
    }
    fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.unit.list(filter, page)
    }
    fn create(&mut self, entity: Entity) -> Result<Record> {
        self.unit.create(entity)
    }
    fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record> {
        for id in self.dependents {
            if entity.id() == id {
                self.trace.borrow_mut().push(Action::Dependent(id));
                if id == self.dependents[1] && self.refuse && self.finished_run.is_some() {
                    return Err(StoreError::InvalidFinish(
                        "synthetic dependent refusal".into(),
                    ));
                }
            }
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
impl orch_core::store::finish::FinishWrite for ObservedUnit<'_> {
    fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> Result<FinishOutcome> {
        self.trace.borrow_mut().push(Action::Finish);
        let outcome = self.unit.finish_run(finish, now_ms)?;
        if finish
            .task
            .as_ref()
            .is_some_and(|task| task.next.id == self.root)
            && matches!(outcome, FinishOutcome::Finished(_))
        {
            self.finished_run = Some(finish.run.clone());
        }
        Ok(outcome)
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
impl AttentionWrite for ObservedUnit<'_> {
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
impl EventWrite for ObservedUnit<'_> {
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
        self.trace.borrow_mut().push(Action::Gap);
        self.unit.record_event_gap(run, after_seq, dropped)
    }
    fn prune_events(&mut self, run: &str, max_rows: usize) -> Result<PruneResult> {
        self.unit.prune_events(run, max_rows)
    }
}
impl ExpiryWrite for ObservedUnit<'_> {}
impl IntentWrite for ObservedUnit<'_> {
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
impl LeaseWrite for ObservedUnit<'_> {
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
impl RequestKeyWrite for ObservedUnit<'_> {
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
impl RetryWrite for ObservedUnit<'_> {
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
