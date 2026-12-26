//! E386 C15: a dependent write that can never succeed is submitted once and held
//! by the live owner. Every other failure keeps the answer it had.

use std::sync::atomic::{AtomicUsize, Ordering};

use orch_core::store::attention::DiagnosticClass;
use orch_core::store::{
    Page, Revision,
    attention::{
        Attention, AttentionCursor, AttentionFacts, AttentionFilter, AttentionPage, AttentionWrite,
        ResolutionReason,
    },
    events::{AppendResult, EventWrite, PruneResult, SequencedEvent},
    expiry::ExpiryWrite,
    intents::{self, IntentWrite},
    leases::{ClaimOutcome, ClaimedRunOutcome, LeaseWrite},
    request_keys::{KeyCheck, RequestKeyWrite, RequestScope},
    retries::{RetryCursor, RetryPage, RetryWrite},
};

use super::super::super::assembly::{Request as Dispatch, recovery_fixture};
use super::super::super::pause;
use super::*;
use crate::container::finish_spool::port::{
    Result as SpoolResult, SelectedFinish, Selection, SpoolError, TraversalStep,
};

/// A dependent the root's cascade reaches first, and can fail on its own.
const FREE: &str = "free";

/// The operation of the unit a fault answers in place of the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    List,
    LeaseRead,
    Update,
    RetryDelete,
    /// The write itself answers an opaque failure whatever the unit said, as an
    /// adapter does when it cannot prove the rollback.
    Rollback,
}

#[derive(Clone, Copy)]
struct Fault {
    at: At,
    answer: fn() -> StoreError,
}

fn invalid_finish() -> StoreError {
    StoreError::InvalidFinish("controlled".into())
}
fn invalid_intent() -> StoreError {
    StoreError::InvalidIntent("controlled".into())
}
fn unrepresentable() -> StoreError {
    StoreError::Unrepresentable
}
fn backend() -> StoreError {
    StoreError::Backend(orch_core::Error::other("controlled"))
}
fn exhausted() -> StoreError {
    StoreError::CounterExhausted
}
fn stale() -> StoreError {
    StoreError::StaleRevision {
        kind: EntityKind::Task,
        id: FREE.into(),
        expected: Revision::ONE,
        actual: None,
    }
}

/// The store's own unit, answering `fault` for the dependent [`FREE`].
struct Controlled<'a> {
    unit: &'a mut dyn UnitOfWork,
    fault: Option<Fault>,
    fired: Arc<AtomicUsize>,
}

impl Controlled<'_> {
    fn check(&self, at: At) -> Result<()> {
        match self.fault {
            Some(fault) if fault.at == at => {
                self.fired.fetch_add(1, Ordering::SeqCst);
                Err((fault.answer)())
            }
            _ => Ok(()),
        }
    }
}

impl UnitOfWork for Controlled<'_> {
    fn caller(&self) -> &Caller {
        self.unit.caller()
    }
    fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        self.unit.get(kind, id)
    }
    fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.check(At::List)?;
        self.unit.list(filter, page)
    }
    fn create(&mut self, entity: Entity) -> Result<Record> {
        self.unit.create(entity)
    }
    fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record> {
        if entity.id() == FREE {
            self.check(At::Update)?;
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
impl orch_core::store::finish::FinishWrite for Controlled<'_> {
    fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> Result<FinishOutcome> {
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
impl AttentionWrite for Controlled<'_> {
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
impl EventWrite for Controlled<'_> {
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
impl ExpiryWrite for Controlled<'_> {}
impl IntentWrite for Controlled<'_> {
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
impl LeaseWrite for Controlled<'_> {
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
        if task == FREE {
            self.check(At::LeaseRead)?;
        }
        self.unit.get_lease(task)
    }
    fn get_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
        self.unit.get_agent_lease(agent)
    }
    fn list_leases(&self) -> Result<Vec<Lease>> {
        self.unit.list_leases()
    }
}
impl RequestKeyWrite for Controlled<'_> {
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
impl RetryWrite for Controlled<'_> {
    fn put_retry(&mut self, retry: &Retry) -> Result<()> {
        self.unit.put_retry(retry)
    }
    fn delete_retry(&mut self, task: &str) -> Result<bool> {
        if task == FREE {
            self.check(At::RetryDelete)?;
        }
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

/// Counts every daemon-owned submission and runs it over a controlled unit.
struct Submissions {
    inner: Arc<dyn Storage>,
    fault: Mutex<Option<Fault>>,
    count: AtomicUsize,
    fired: Arc<AtomicUsize>,
}

impl Submissions {
    fn over(inner: Arc<dyn Storage>, fault: Option<Fault>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fault: Mutex::new(fault),
            count: AtomicUsize::new(0),
            fired: Default::default(),
        })
    }
    fn count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }
    fn repair(&self) {
        *self.fault.lock().unwrap() = None;
    }
}

#[async_trait::async_trait]
impl Storage for Submissions {
    async fn read(&self, c: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(c).await
    }
    async fn write(&self, c: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.inner.write(c, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        c: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.count.fetch_add(1, Ordering::SeqCst);
        let fault = *self.fault.lock().unwrap();
        let fired = self.fired.clone();
        let written = self
            .inner
            .write_daemon_owned(
                c,
                lane,
                Box::new(move |unit| work(&mut Controlled { unit, fault, fired })),
                evidence,
            )
            .await;
        match fault {
            Some(fault) if fault.at == At::Rollback => written.map_err(|_| (fault.answer)()),
            _ => written,
        }
    }
}

/// A dependent refusal of one of the three permanent kinds.
#[derive(Clone, Copy, Debug)]
enum Refusal {
    /// A real dependent write at a time no stored task can hold: the root keeps
    /// its own `finished_at`, the dependents are stamped from the finish's clock.
    RealClock,
    /// A controlled unit, at each of the two dependent writes.
    Update,
    RetryDelete,
    /// A controlled unit answering `InvalidIntent`: a permanent kind no write of
    /// a cascade gives by itself, since it asks for no removal (E464).
    Intent,
}

const REFUSALS: [Refusal; 4] = [
    Refusal::RealClock,
    Refusal::Update,
    Refusal::RetryDelete,
    Refusal::Intent,
];

impl Refusal {
    fn answer(self) -> StoreError {
        match self {
            Self::Intent => invalid_intent(),
            Self::RealClock => unrepresentable(),
            Self::Update | Self::RetryDelete => invalid_finish(),
        }
    }
    fn fault(self) -> Option<Fault> {
        let (at, answer): (At, fn() -> StoreError) = match self {
            Self::RealClock => return None,
            Self::Update => (At::Update, invalid_finish),
            Self::RetryDelete => (At::RetryDelete, invalid_finish),
            Self::Intent => (At::Update, invalid_intent),
        };
        Some(Fault { at, answer })
    }
    /// The root on its last attempt with the dependents that refuse it.
    async fn seed(self, storage: &dyn Storage) -> FinishRecord {
        let mut record = last_attempt(storage).await;
        write(storage, |unit| {
            unit.create(dependent(FREE, TaskStatus::Todo, &[ROOT]))?;
            Ok(())
        })
        .await;
        if matches!(self, Self::RealClock) {
            record.policy.now_ms = UNSTORABLE_MS;
        }
        record
    }
    /// Removes the cause: the dependents no longer refuse.
    async fn repair(self, storage: &dyn Storage, submissions: &Submissions) {
        submissions.repair();
        if !matches!(self, Self::RealClock) {
            return;
        }
        write(storage, |unit| {
            let row = unit.get(EntityKind::Task, FREE)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                panic!("expected task")
            };
            task.status = TaskStatus::Cancelled;
            unit.update(Entity::Task(task), row.revision).map(|_| ())
        })
        .await;
    }
}

/// Ends a wait for a write that a regression never makes.
async fn within(wait: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(std::time::Duration::from_secs(30), wait)
        .await
        .expect("the faulted write is made");
}

fn kind_of(error: &StoreError) -> std::mem::Discriminant<StoreError> {
    std::mem::discriminant(error)
}

async fn gaps(storage: &dyn Storage) -> usize {
    let view = storage.read(caller()).await.unwrap();
    view.read_event_gaps("run_a_root").await.unwrap().len()
}

fn owner_over(
    storage: Arc<Submissions>,
    spool: Arc<dyn FinishSpool>,
    lineage: &str,
    bus: &Arc<EventBus>,
) -> Arc<Owner> {
    let owner = Owner::new(storage, spool, caller(), lineage.to_owned());
    owner.publish_to(bus.clone());
    owner
}

#[tokio::test]
async fn the_roots_event_gaps_are_judged_before_any_dependent() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let mut record = Refusal::RealClock.seed(s).await;
        // The root's own fault: its stored gap disagrees with the finish's.
        write(s, |unit| unit.record_event_gap("run_a_root", 0, 5)).await;
        record.event_gaps = vec![(0, 3)];
        let before = state(s).await;

        let answer = finish_attempt_guarded(s, caller(), record.clone(), false).await;

        assert!(
            matches!(answer, Err(StoreError::InvalidEvents(_))),
            "{kind}: {:?}",
            answer.err()
        );
        assert_eq!(state(s).await, before, "{kind}");

        // The guarded owner subtracts this already recorded interval. The
        // dependent's own refusal can now be reached, with no effects emitted.
        let (bus, seen) = listen();
        let storage = Submissions::over(f.storage.clone(), None);
        let owner = owner_over(storage.clone(), spool(&f).await, &record.lineage, &bus);
        assert_eq!(
            owner.submit(record).await,
            Ok(Disposition::RecoveryRequired),
            "{kind}"
        );
        assert_eq!(storage.count(), 1, "{kind}");
        assert_eq!(state(s).await, before, "{kind}");
        assert_eq!(gaps(s).await, 1, "{kind}");
        assert!(seen.lock().unwrap().is_empty(), "{kind}");
    }
}

#[tokio::test]
async fn a_refused_dependent_write_keeps_its_own_error() {
    for refusal in REFUSALS {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let mut record = refusal.seed(s).await;
            record.event_gaps = vec![(0, 3)];
            let storage = Submissions::over(f.storage.clone(), refusal.fault());
            let before = state(s).await;

            let answer = finish_attempt_guarded(storage.as_ref(), caller(), record, false).await;

            assert_eq!(
                answer.err().as_ref().map(kind_of),
                Some(kind_of(&refusal.answer())),
                "{refusal:?} {kind}"
            );
            // Whole rollback: the root's gap went with everything else.
            assert_eq!(state(s).await, before, "{refusal:?} {kind}");
            assert_eq!(gaps(s).await, 0, "{refusal:?} {kind}");
            assert_eq!(storage.count(), 1, "{refusal:?} {kind}");
        }
    }
}

#[tokio::test]
async fn a_protected_refusal_is_submitted_once_and_held_by_the_live_owner() {
    for refusal in REFUSALS {
        for kind in ["file", "sqlite"] {
            let case = format!("{refusal:?} {kind}");
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let root = refusal.seed(s).await;
            let spool = spool(&f).await;
            let (bus, seen) = listen();
            let storage = Submissions::over(f.storage.clone(), refusal.fault());
            let before = state(s).await;

            let owner = owner_over(storage.clone(), spool.clone(), &root.lineage, &bus);
            assert!(owner.recover().await.unwrap().claims_allowed());
            for _ in 0..2 {
                assert_eq!(
                    owner.submit(root.clone()).await,
                    Ok(Disposition::RecoveryRequired),
                    "{case}"
                );
            }
            for _ in 0..3 {
                let report = owner.recover().await.unwrap();
                assert!(
                    report.recovery_required && !report.claims_allowed(),
                    "{case}"
                );
                // Its facts are durable: nothing is held only in memory.
                assert_eq!(report.unspooled, 0, "{case}");
            }
            assert_eq!(storage.count(), 1, "{case}");
            // The owner keeps the write's own error with the protected record.
            let kept = owner.refusal(&root).await.expect("protected");
            assert_eq!(kept, refusal.answer().to_string(), "{case}");
            assert_eq!(state(s).await, before, "{case}");
            assert!(spooled(spool.as_ref()).await, "{case}");
            assert!(seen.lock().unwrap().is_empty(), "{case}");
            // Startup recovery may not judge the run.
            assert!(owner.custody_free("run_a_root").await.is_none(), "{case}");
            owner.shutdown().await.unwrap();

            // A restart alone releases nothing: one replay, refused and held.
            let restarted = owner_over(storage.clone(), spool.clone(), &root.lineage, &bus);
            for _ in 0..3 {
                let report = restarted.recover().await.unwrap();
                assert!(
                    report.recovery_required && !report.claims_allowed(),
                    "{case}"
                );
            }
            assert_eq!(storage.count(), 2, "{case}");
            assert_eq!(state(s).await, before, "{case}");

            // A repair does not make the live owner try again.
            refusal.repair(s, &storage).await;
            let repaired = state(s).await;
            for _ in 0..3 {
                assert!(
                    !restarted.recover().await.unwrap().claims_allowed(),
                    "{case}"
                );
            }
            assert_eq!(storage.count(), 2, "{case}");
            assert_eq!(state(s).await, repaired, "{case}");
            assert!(spooled(spool.as_ref()).await, "{case}");
            restarted.shutdown().await.unwrap();

            // The next start replays it once and it commits whole.
            let settled = owner_over(storage.clone(), spool.clone(), &root.lineage, &bus);
            let report = replayed(&settled).await;
            assert!(report.claims_allowed(), "{case} {report:?}");
            replayed(&settled).await;
            assert_eq!(storage.count(), 3, "{case}");
            assert!(!spooled(spool.as_ref()).await, "{case}");
            assert!(state(s).await.failed(ROOT), "{case}");
            let cascaded: BTreeSet<String> = match refusal {
                Refusal::RealClock => BTreeSet::new(),
                Refusal::Update | Refusal::RetryDelete | Refusal::Intent => {
                    [FREE.to_owned()].into()
                }
            };
            assert_announced(&seen.lock().unwrap(), &cascaded);
        }
    }
}

#[tokio::test]
async fn a_protected_refusal_holds_claims_without_its_file() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = Refusal::RealClock.seed(s).await;
        let spool = spool(&f).await;
        let (bus, _) = listen();
        let storage = Submissions::over(f.storage.clone(), None);
        let owner = owner_over(storage.clone(), spool.clone(), &root.lineage, &bus);
        assert_eq!(
            owner.submit(root.clone()).await,
            Ok(Disposition::RecoveryRequired)
        );
        // Lost under the live owner: nothing has settled or disposed of it.
        let file = spool.select_exact(root).await.unwrap().unwrap();
        file.acknowledge().await.unwrap();

        for _ in 0..3 {
            let report = owner.recover().await.unwrap();
            assert!(!spooled(spool.as_ref()).await, "{kind}");
            assert!(
                report.recovery_required && !report.claims_allowed(),
                "{kind}"
            );
        }
        assert_eq!(storage.count(), 1, "{kind}");
        assert!(owner.custody_free("run_a_root").await.is_none(), "{kind}");
    }
}

/// A spool that cannot publish while `down`.
struct Unpublishable {
    inner: Arc<dyn FinishSpool>,
    down: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl FinishSpool for Unpublishable {
    async fn persist(&self, record: FinishRecord) -> SpoolResult<()> {
        if self.down.load(Ordering::SeqCst) {
            return Err(SpoolError::Unavailable);
        }
        self.inner.persist(record).await
    }
    async fn select(&self) -> SpoolResult<Selection> {
        self.inner.select().await
    }
    async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
        self.inner.traverse(cursor).await
    }
    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
        self.inner.select_exact(record).await
    }
}

#[tokio::test]
async fn an_unpublished_protected_refusal_is_kept_and_not_submitted_again() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = Refusal::RealClock.seed(s).await;
        let spool = Arc::new(Unpublishable {
            inner: spool(&f).await,
            down: true.into(),
        });
        let (bus, _) = listen();
        let storage = Submissions::over(f.storage.clone(), None);
        let owner = owner_over(storage.clone(), spool.clone(), &root.lineage, &bus);
        assert_eq!(
            owner.submit(root.clone()).await,
            Ok(Disposition::RecoveryRequired),
            "{kind}"
        );
        for _ in 0..2 {
            let report = owner.recover().await.unwrap();
            assert_eq!(report.unspooled, 1, "{kind}");
            assert!(!report.claims_allowed(), "{kind}");
        }
        assert_eq!(owner.unsafe_finishes().await, vec![root.run.clone()]);

        // Publication recovers on its own; the finish is not submitted with it.
        spool.down.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            let report = owner.recover().await.unwrap();
            assert!(
                report.recovery_required && !report.claims_allowed(),
                "{kind}"
            );
        }
        assert_eq!(owner.report().await.unspooled, 0, "{kind}");
        assert!(spooled(spool.as_ref()).await, "{kind}");
        assert_eq!(storage.count(), 1, "{kind}");
    }
}

#[tokio::test]
async fn only_a_dependents_own_permanent_write_refusal_is_held() {
    // A permanent kind from a read is not a dependent write: the finish answers
    // it as it always has, by closing.
    for fault in [
        Fault {
            at: At::List,
            answer: unrepresentable,
        },
        Fault {
            at: At::LeaseRead,
            answer: invalid_finish,
        },
    ] {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let root = Refusal::Update.seed(s).await;
            let storage = Submissions::over(f.storage.clone(), Some(fault));
            let (bus, seen) = listen();
            let owner = owner_over(storage.clone(), spool(&f).await, &root.lineage, &bus);

            assert_eq!(
                owner.submit(root).await,
                Ok(Disposition::Closed),
                "{:?} {kind}",
                fault.at
            );
            assert_eq!(storage.count(), 2, "{:?} {kind}", fault.at);
            assert!(!owner.report().await.recovery_required);
            assert!(seen.lock().unwrap().is_empty());
        }
    }
    // The root's own refusal closes it too, whatever its dependents would say.
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let mut root = Refusal::Update.seed(s).await;
        root.policy.attempt += 1;
        root.policy.max_attempts += 1;
        let storage = Submissions::over(f.storage.clone(), Refusal::Update.fault());
        let (bus, _) = listen();
        let owner = owner_over(storage.clone(), spool(&f).await, &root.lineage, &bus);
        assert_eq!(owner.submit(root).await, Ok(Disposition::Closed), "{kind}");
        assert!(!owner.report().await.recovery_required);
    }
    // Transient dependent failures are submitted again and commit.
    for answer in [backend as fn() -> StoreError, stale] {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let root = Refusal::Update.seed(s).await;
            let storage = Submissions::over(
                f.storage.clone(),
                Some(Fault {
                    at: At::Update,
                    answer,
                }),
            );
            let (bus, _) = listen();
            let owner = owner_over(storage.clone(), spool(&f).await, &root.lineage, &bus);
            let repair = async {
                within(async {
                    while storage.fired.load(Ordering::SeqCst) == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                })
                .await;
                storage.repair();
            };

            let (answer, ()) = tokio::join!(owner.submit(root), repair);

            assert_eq!(answer, Ok(Disposition::Committed), "{kind}");
            assert!(storage.count() >= 2, "{kind}");
            assert!(state(s).await.failed(FREE), "{kind}");
        }
    }
    // An exhausted counter parks as it always has, and is tried again later.
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = Refusal::Update.seed(s).await;
        let storage = Submissions::over(
            f.storage.clone(),
            Some(Fault {
                at: At::Update,
                answer: exhausted,
            }),
        );
        let (bus, _) = listen();
        let owner = owner_over(storage.clone(), spool(&f).await, &root.lineage, &bus);
        assert_eq!(
            owner.submit(root.clone()).await,
            Ok(Disposition::CounterExhausted),
            "{kind}"
        );
        let report = owner.report().await;
        assert!(report.counter_exhausted && !report.recovery_required);
        storage.repair();
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        assert_eq!(
            owner.submit(root).await,
            Ok(Disposition::Committed),
            "{kind}"
        );
        assert_eq!(storage.count(), 2, "{kind}");
    }
}

#[tokio::test]
async fn an_unproven_rollback_keeps_the_writes_own_answer() {
    for kind in ["file", "sqlite"] {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = Refusal::RealClock.seed(s).await;
        let unproven = Some(Fault {
            at: At::Rollback,
            answer: backend,
        });
        let storage = Submissions::over(f.storage.clone(), unproven);

        let answer = finish_attempt_guarded(storage.as_ref(), caller(), root.clone(), false).await;

        assert!(
            matches!(answer, Err(StoreError::Backend(_))),
            "{kind}: {:?}",
            answer.err()
        );
        // The owner takes it for the transient failure it is: it submits again,
        // and protects the record only once the refusal itself is answered.
        let (bus, _) = listen();
        let owner = owner_over(storage.clone(), spool(&f).await, &root.lineage, &bus);
        let first = storage.count();
        let repair = async {
            within(async {
                while storage.count() == first {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await;
            storage.repair();
        };

        let (answer, ()) = tokio::join!(owner.submit(root.clone()), repair);

        assert_eq!(answer, Ok(Disposition::RecoveryRequired), "{kind}");
        assert!(storage.count() - first >= 2, "{kind}");
        let kept = owner.refusal(&root).await.expect("protected");
        assert_eq!(kept, unrepresentable().to_string(), "{kind}");
    }
}

#[tokio::test]
async fn a_protected_refusal_leaves_the_tail_beyond_its_batch_reachable_on_files() {
    tail_beyond_a_batch("file").await;
}

#[tokio::test]
async fn a_protected_refusal_leaves_the_tail_beyond_its_batch_reachable_on_sqlite() {
    tail_beyond_a_batch("sqlite").await;
}

async fn tail_beyond_a_batch(kind: &str) {
    // More than the 256 entries one recovery pass examines.
    const PARKED: usize = 260;
    {
        let f = Fixture::new(kind).await;
        let s = f.storage.as_ref();
        let root = Refusal::RealClock.seed(s).await;
        let first = seed_for(s, "p", "run_b_tail", "tail", "agt_tail").await;
        let second = seed_for(s, "p", "run_c_late", "late", "agt_late").await;
        let spool = spool(&f).await;
        let (bus, _) = listen();
        let storage = Submissions::over(f.storage.clone(), None);
        let owner = owner_over(storage.clone(), spool.clone(), &root.lineage, &bus);
        assert_eq!(
            owner.submit(root.clone()).await,
            Ok(Disposition::RecoveryRequired)
        );
        // Entries of another project are kept without a write.
        for n in 0..PARKED {
            let mut foreign = root.clone();
            foreign.project = "other".into();
            foreign.run = format!("run_parked_{n}");
            foreign.outcome.error = None;
            foreign.outcome.error_kind = None;
            spool.persist(foreign).await.unwrap();
        }
        spool.persist(first).await.unwrap();

        let report = owner.recover().await.unwrap();
        assert!(
            !report.recovered && report.unexamined != 0,
            "{kind} {report:?}"
        );
        // The inventory changes under the unfinished walk.
        spool.persist(second).await.unwrap();
        let mut done = false;
        for _ in 0..8 {
            let report = owner.recover().await.unwrap();
            assert!(!report.claims_allowed(), "{kind}");
            let after = state(s).await;
            done = after.task("tail").status == TaskStatus::Retrying
                && after.task("late").status == TaskStatus::Retrying;
            if done && report.recovered {
                break;
            }
        }
        assert!(done, "{kind}: the tail was not reached");
        // The refused finish and the two healthy ones, once each.
        assert_eq!(storage.count(), 3, "{kind}");
        assert_eq!(state(s).await.task(ROOT).status, TaskStatus::InProgress);
    }
}

#[tokio::test]
async fn a_protected_refusal_closes_both_claim_gates() {
    const GOAL: &str = "gol_refusal";
    let asked = |explicit| Dispatch {
        task: "ended".into(),
        agent: "agt_root".into(),
        key: format!("synthetic-refusal-{explicit}"),
        explicit,
    };
    for refused in [true, false] {
        let root_dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(root_dir.path().join(".orchestry")).unwrap();
        let data = recovery_fixture::data(&root_dir.path().join("data"));
        let spool = finish_spool::open(data.clone()).await.unwrap();
        let engine = recovery_fixture::assembled(root_dir.path(), data, caller()).await;
        let s = engine.storage.as_ref();
        let mut record = last_attempt(s).await;
        if refused {
            record.policy.now_ms = UNSTORABLE_MS;
        }
        write(s, move |unit| {
            let goal = serde_json::from_value(serde_json::json!({
                "id": GOAL, "title": "synthetic", "description": "", "status": "active",
                "created_at": orch_core::clock::iso_from_epoch_ms(0)
            }))
            .unwrap();
            unit.create(Entity::Goal(Box::new(goal)))?;
            unit.create(dependent("ended", TaskStatus::Done, &[]))?;
            unit.create(dependent(FREE, TaskStatus::Todo, &[ROOT]))?;
            Ok(())
        })
        .await;
        spool.persist(record).await.unwrap();

        // The gate of every other claim.
        let paused = engine
            .lifecycle
            .pause_goal(pause::Request {
                goal: GOAL.into(),
                revision: Revision::ONE,
                key: "synthetic-refusal-pause".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            paused,
            if refused {
                pause::Outcome::RecoveryPending
            } else {
                pause::Outcome::Paused
            }
        );
        // The dispatch gate. A finished task is refused either way; only the
        // reason tells whether the gate was passed.
        for explicit in [false, true] {
            let completion = engine
                .lifecycle
                .dispatch(asked(explicit))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(
                completion.block_kind() == Some("recovery"),
                refused,
                "{refused} {completion:?}"
            );
        }
        assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
    }
}

/// A spent retry budget with one dependent the exhaustion reaches.
async fn spent_root(storage: &dyn Storage) -> Record {
    const SPENT: &str = "spent";
    write(storage, |unit| {
        let row = unit.create(dependent(SPENT, TaskStatus::Retrying, &[]))?;
        let Entity::Task(mut task) = row.entity else {
            panic!("expected task")
        };
        task.attempts = task.max_attempts;
        unit.update(Entity::Task(task), row.revision)?;
        unit.create(dependent(FREE, TaskStatus::Todo, &[SPENT]))?;
        Ok(())
    })
    .await;
    state(storage).await.tasks[SPENT].clone()
}

async fn exhaust(storage: &dyn Storage, root: Record) -> Result<Vec<OrchestratorEvent>> {
    let reason = "retry budget exhausted".into();
    super::super::super::permanent_failure::exhausted(storage, caller(), root, reason, 2_000).await
}

#[tokio::test]
async fn an_exhaustion_refused_at_a_remaining_write_changes_nothing() {
    for at in [At::Update, At::RetryDelete] {
        for kind in ["file", "sqlite"] {
            let f = Fixture::new(kind).await;
            let s = f.storage.as_ref();
            let root = spent_root(s).await;
            let fault = Fault {
                at,
                answer: invalid_finish,
            };
            let storage = Submissions::over(f.storage.clone(), Some(fault));
            let before = state(s).await;

            let answer = exhaust(storage.as_ref(), root).await;

            assert!(
                matches!(answer, Err(StoreError::InvalidFinish(_))),
                "{at:?} {kind}: {answer:?}"
            );
            // The root had already been written when the dependent refused.
            assert_eq!(storage.fired.load(Ordering::SeqCst), 1, "{at:?} {kind}");
            assert_eq!(state(s).await, before, "{at:?} {kind}");
        }
    }
}

#[tokio::test]
async fn an_unknown_sqlite_commit_of_an_exhaustion_is_proved_by_its_rows() {
    for (fault, committed) in [
        (CommitFault::CommittedUnknown, true),
        (CommitFault::RolledBackUnknown, false),
    ] {
        let (_root, _data, sql, control) = synthetic_sqlite();
        let storage: Arc<dyn Storage> = Arc::new(sql);
        let s = storage.as_ref();
        let root = spent_root(s).await;
        let before = state(s).await;

        control.arm(fault).unwrap();
        let answer = exhaust(s, root).await;

        let after = state(s).await;
        if committed {
            assert_eq!(answer.unwrap().len(), 3, "{fault:?}");
            assert!(after.failed("spent") && after.failed(FREE), "{fault:?}");
            assert!(after.intents.is_empty(), "{fault:?}");
        } else {
            assert!(answer.is_err(), "{fault:?}: {answer:?}");
            assert_eq!(after, before, "{fault:?}");
        }
        control
            .arm(fault)
            .expect("the exhaustion consumed the fault");
    }
}
