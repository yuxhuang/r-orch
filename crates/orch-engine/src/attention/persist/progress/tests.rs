//! Page progress in both persistence walks (#1123), over scripted pages.

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::RunUsage;
use orch_core::store::attention::DiagnosticClass;
use orch_core::store::attention::{
    Attention, AttentionCursor, AttentionFacts, AttentionFilter, AttentionPage, AttentionRead,
    AttentionWrite, MAX_ATTENTION_PAGE, Resolution, ResolutionReason,
};
use orch_core::store::events::{AppendResult, EventWrite, PruneResult, SequencedEvent};
use orch_core::store::expiry::ExpiryWrite;
use orch_core::store::fake::FakeStorage;
use orch_core::store::finish::{FinishOutcome, FinishWrite, ProjectTotals, RunFinish, RunResult};
use orch_core::store::intents::{self, Intent, IntentPayload, IntentWrite};
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, LeaseWrite, NewLease};
use orch_core::store::request_keys::{KeyCheck, RequestKeyWrite, RequestScope};
use orch_core::store::retries::{Retry, RetryCursor, RetryPage, RetryWrite};
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, Page, PageRequest, Principal,
    ReadSnapshot, Record, Result, Revision, Storage, StorageExt, StoreError, UnitOfWork, WriteWork,
};

use super::super::{Evaluator, Subject};
use super::sight_with;
use crate::attention::WaitingWork;
use crate::container::diagnostic_fixture::Fixture;

const PROJECT: &str = "p1";
/// Bounds a wait on the writer or the subject, never a delay the test relies on.
const PATIENCE: Duration = Duration::from_secs(10);

type Request = (AttentionFilter, Option<AttentionCursor>, usize);

/// Answers page requests in order and records them. A request past the script
/// gets an error no check produces, so an unchecked walk ends rather than loops.
struct Script {
    pages: Mutex<VecDeque<Result<AttentionPage>>>,
    requests: Mutex<Vec<Request>>,
}

impl Script {
    fn new(pages: impl IntoIterator<Item = Result<AttentionPage>>) -> Self {
        Self {
            pages: Mutex::new(pages.into_iter().collect()),
            requests: Mutex::default(),
        }
    }

    fn answer(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.requests
            .lock()
            .unwrap()
            .push((filter, after.cloned(), limit));
        let page = self.pages.lock().unwrap().pop_front();
        page.unwrap_or(Err(StoreError::CounterExhausted))
    }

    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl AttentionRead for Script {
    async fn read_attention(&self, _id: u64) -> Result<Option<Attention>> {
        Ok(None)
    }

    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.answer(filter, after, limit)
    }
}

fn row(id: u64, facts: AttentionFacts) -> Attention {
    Attention {
        id,
        facts,
        opened_at: 0,
        acknowledgement: None,
        resolution: None,
        revision: Revision::ONE,
    }
}

/// A row of another subject than the dispatch one the walks look for.
fn other(id: u64) -> Attention {
    row(
        id,
        AttentionFacts::StrandedLease {
            run: format!("run_{id}"),
            task: "tsk_1".into(),
            lineage: "0123456789abcdef0123456789abcdef".into(),
            epoch: 1,
            task_in_progress: true,
            agent_busy: false,
        },
    )
}

fn dispatch_row(id: u64) -> Attention {
    row(
        id,
        AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 1,
            oldest_waiting_at: 0,
        },
    )
}

fn resolved(mut row: Attention) -> Attention {
    row.resolution = Some(Resolution {
        reason: ResolutionReason::DispatchEnabled,
        at: 0,
    });
    row
}

fn next(id: u64) -> Option<AttentionCursor> {
    Some(AttentionCursor::after(PROJECT, AttentionFilter::All, id))
}

fn page(items: Vec<Attention>, next: Option<AttentionCursor>) -> Result<AttentionPage> {
    Ok(AttentionPage { items, next })
}

/// The requests of a walk that stops at its `pages`th page.
fn walk_requests(pages: usize, anchor: u64) -> Vec<Request> {
    [None, next(anchor)]
        .into_iter()
        .take(pages)
        .map(|after| (AttentionFilter::All, after, MAX_ATTENTION_PAGE))
        .collect()
}

type Pages = Vec<Result<AttentionPage>>;

/// Each script's last page must be refused.
fn bad_pages() -> Vec<(&'static str, Pages)> {
    let over = |from: u64| {
        (from..=from + MAX_ATTENTION_PAGE as u64)
            .map(other)
            .collect()
    };
    let first = |items, next| vec![page(items, next)];
    let later = |items, cursor| vec![page(vec![other(5)], next(5)), page(items, cursor)];
    let pair = || vec![other(1), other(2)];
    let foreign = |project, filter| Some(AttentionCursor::after(project, filter, 2));
    vec![
        ("over limit", first(over(1), None)),
        ("repeated id", first(vec![other(2), other(2)], None)),
        ("descending ids", first(vec![other(3), other(2)], None)),
        ("id zero", first(vec![other(0)], None)),
        ("empty and continuing", first(vec![], next(0))),
        ("cursor before the last row", first(pair(), next(1))),
        ("cursor past the last row", first(pair(), next(3))),
        (
            "cursor of another project",
            first(pair(), foreign("p2", AttentionFilter::All)),
        ),
        (
            "cursor of another filter",
            first(pair(), foreign(PROJECT, AttentionFilter::Open)),
        ),
        ("later over limit", later(over(6), None)),
        ("later empty", later(vec![], None)),
        ("later empty and continuing", later(vec![], next(5))),
        ("later repeats the anchor", later(vec![other(5)], None)),
        ("later goes back", later(vec![other(3)], None)),
        ("later cursor stands still", later(vec![other(9)], next(5))),
    ]
}

async fn read_walk(script: &Script) -> Result<Option<Attention>> {
    sight_with(&Subject::Dispatch(PROJECT.into()), async || {
        Ok((PROJECT.into(), script))
    })
    .await
}

#[tokio::test]
async fn the_sighting_refuses_a_page_without_progress_and_reads_no_further() {
    for (case, pages) in bad_pages() {
        let expected = walk_requests(pages.len(), 5);
        let script = Script::new(pages);
        let result = read_walk(&script).await;
        assert!(
            matches!(result, Err(StoreError::InvalidCursor)),
            "{case}: {result:?}"
        );
        assert_eq!(script.requests(), expected, "{case}");
    }
}

#[tokio::test]
async fn the_sighting_keeps_the_newest_match_of_a_sound_walk() {
    let empty = Script::new([page(vec![], None)]);
    assert_eq!(read_walk(&empty).await.unwrap(), None);
    assert_eq!(empty.requests(), walk_requests(1, 0));

    for (last, newest) in [(dispatch_row(9), 9), (other(9), 2)] {
        let script = Script::new([
            page(vec![resolved(dispatch_row(2)), other(5)], next(5)),
            page(vec![last, other(12)], None),
        ]);
        let found = read_walk(&script).await.unwrap();
        assert_eq!(found.map(|row| row.id), Some(newest));
        assert_eq!(script.requests(), walk_requests(2, 5));
    }
}

#[tokio::test]
async fn a_failed_read_without_a_lost_continuation_gives_no_sighting() {
    let script = Script::new([Err(StoreError::InvalidCursor)]);
    let result = read_walk(&script).await;
    assert!(
        matches!(result, Err(StoreError::InvalidCursor)),
        "{result:?}"
    );
    assert_eq!(script.requests(), walk_requests(1, 0));

    let script = Script::new([
        page(vec![dispatch_row(5)], next(5)),
        Err(StoreError::Unrepresentable),
    ]);
    let result = read_walk(&script).await;
    assert!(
        matches!(result, Err(StoreError::Unrepresentable)),
        "{result:?}"
    );
    assert_eq!(script.requests(), walk_requests(2, 5));
}

/// A store whose next daemon-owned unit reads its attention pages
/// from a script. Sightings and every other operation reach the store.
struct Faulty {
    inner: Arc<dyn Storage>,
    script: Mutex<Option<Arc<Script>>>,
    /// Attention writes attempted by scripted units.
    writes: Arc<AtomicUsize>,
}

impl Default for Faulty {
    fn default() -> Self {
        Self::new(Arc::new(FakeStorage::default()))
    }
}

impl Faulty {
    fn new(inner: Arc<dyn Storage>) -> Self {
        Self {
            inner,
            script: Mutex::default(),
            writes: Arc::default(),
        }
    }

    fn arm(&self, pages: Pages) -> Arc<Script> {
        let script = Arc::new(Script::new(pages));
        *self.script.lock().unwrap() = Some(script.clone());
        script
    }

    async fn rows(&self) -> Vec<Attention> {
        let snapshot = self.read(caller()).await.unwrap();
        let page = snapshot
            .read_attention_page(AttentionFilter::All, None, MAX_ATTENTION_PAGE)
            .await
            .unwrap();
        page.items
    }
}

fn principal() -> Principal {
    Principal::Owner {
        identity: "synthetic".into(),
    }
}

fn caller() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: principal(),
    }
}

#[async_trait]
impl Storage for Faulty {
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
        let script = self.script.lock().unwrap().take();
        let work: WriteWork = match script {
            Some(script) => {
                let writes = self.writes.clone();
                Box::new(move |unit| {
                    work(&mut Scripted {
                        unit,
                        script,
                        writes,
                    })
                })
            }
            None => work,
        };
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// One dispatch evaluation with work waiting and dispatch off: an Open step.
async fn evaluate(evaluator: &Evaluator) -> Result<Option<Attention>> {
    let waiting = WaitingWork {
        tasks: NonZeroU64::MIN,
        oldest_waiting_at: 0,
    };
    let evaluation =
        evaluator.dispatch_off(PROJECT, async || Ok((false, Some(waiting), 1_000_000)));
    tokio::time::timeout(PATIENCE, evaluation)
        .await
        .expect("the writer or the subject is still held")
}

#[tokio::test]
async fn the_writer_walk_refuses_a_page_without_progress_and_writes_nothing() {
    let later_failure = (
        "later failed read",
        vec![
            page(vec![other(5)], next(5)),
            Err(StoreError::Unrepresentable),
        ],
    );
    let first_failure = (
        "initial cursor refusal",
        vec![Err(StoreError::InvalidCursor)],
    );
    for (case, pages) in bad_pages()
        .into_iter()
        .chain([first_failure, later_failure])
    {
        let store = Arc::new(Faulty::default());
        let evaluator = Evaluator::new(store.clone(), principal());
        let expected = walk_requests(pages.len(), 5);
        let script = store.arm(pages);

        let result = evaluate(&evaluator).await;
        match case {
            "later failed read" => assert!(
                matches!(result, Err(StoreError::Unrepresentable)),
                "{case}: {result:?}"
            ),
            _ => assert!(
                matches!(result, Err(StoreError::InvalidCursor)),
                "{case}: {result:?}"
            ),
        }
        assert_eq!(script.requests(), expected, "{case}");
        assert_eq!(store.writes.load(Ordering::SeqCst), 0, "{case}");
        assert_eq!(store.rows().await, [], "{case}");

        // The writer and the subject are free, and no id was used up.
        let opened = evaluate(&evaluator).await.unwrap().unwrap();
        assert_eq!(opened.id, 1, "{case}");
        assert_eq!(store.rows().await, [opened], "{case}");
    }
}

#[tokio::test]
async fn the_writer_walk_decides_on_the_newest_match_of_a_sound_walk() {
    // An open item on a later page is found, so nothing is opened over it.
    let store = Arc::new(Faulty::default());
    let evaluator = Evaluator::new(store.clone(), principal());
    let script = store.arm(vec![
        page(vec![resolved(dispatch_row(2)), other(5)], next(5)),
        page(vec![dispatch_row(9)], None),
    ]);
    assert_eq!(evaluate(&evaluator).await.unwrap(), None);
    assert_eq!(script.requests(), walk_requests(2, 5));
    assert_eq!(store.writes.load(Ordering::SeqCst), 0);

    // An empty first page without a cursor is a sound, empty queue.
    let script = store.arm(vec![page(vec![], None)]);
    let opened = evaluate(&evaluator).await.unwrap().unwrap();
    assert_eq!(script.requests(), walk_requests(1, 0));
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
    assert_eq!(store.rows().await, [opened]);
}

/// A real snapshot with short pages and an injected lost continuation.
struct LostCursor {
    snapshot: Box<dyn ReadSnapshot>,
    lose_resume: bool,
    requests: Arc<Mutex<Vec<Request>>>,
}

#[async_trait]
impl AttentionRead for LostCursor {
    async fn read_attention(&self, id: u64) -> Result<Option<Attention>> {
        self.snapshot.read_attention(id).await
    }

    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.requests
            .lock()
            .unwrap()
            .push((filter, after.cloned(), limit));
        if after.is_some() && self.lose_resume {
            return Err(StoreError::InvalidCursor);
        }
        self.snapshot.read_attention_page(filter, after, 1).await
    }
}

async fn sight_restarts(kind: &str, exhaust: bool) {
    let fixture = Fixture::new(kind).await;
    let store = fixture.storage.as_ref();
    store
        .transaction(caller(), Lane::Entities, |unit| {
            unit.open_attention(&dispatch_row(1).facts, 0)?;
            unit.open_attention(&other(2).facts, 0)?;
            unit.open_attention(&other(3).facts, 0)?;
            Ok(())
        })
        .await
        .unwrap();

    let mut reads = 0;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let result = sight_with(&Subject::Dispatch(PROJECT.into()), async || {
        reads += 1;
        if reads == 2 && !exhaust {
            // The discarded first page contained a matching row. Remove it
            // before the next snapshot. Neither new page contains a match.
            store
                .transaction(caller(), Lane::Entities, |unit| {
                    let row = unit.get_attention(1)?.expect("seeded dispatch row");
                    unit.resolve_attention(1, row.revision, ResolutionReason::DispatchEnabled, 1)?;
                    assert_eq!(unit.expire_attention(2, 1)?, 1);
                    Ok(())
                })
                .await?;
        }
        let snapshot = store.read(caller()).await?;
        Ok((
            PROJECT.into(),
            Box::new(LostCursor {
                snapshot,
                lose_resume: exhaust || reads == 1,
                requests: requests.clone(),
            }),
        ))
    })
    .await;

    let first = walk_requests(2, 1);
    if exhaust {
        assert!(
            matches!(result, Err(StoreError::InvalidCursor)),
            "{result:?}"
        );
        assert_eq!(reads, 4);
        assert_eq!(
            *requests.lock().unwrap(),
            [first.clone(), first.clone(), first.clone(), first].concat()
        );
    } else {
        assert_eq!(result.unwrap(), None);
        assert_eq!(reads, 2);
        assert_eq!(
            *requests.lock().unwrap(),
            [first, walk_requests(2, 2)].concat()
        );
    }
}

async fn writer_restarts(kind: &str, exhaust: bool) {
    let fixture = Fixture::new(kind).await;
    let store = Arc::new(Faulty::new(fixture.storage.clone()));
    let evaluator = Evaluator::new(store.clone(), principal());
    let prefix = |anchor| {
        [
            page(vec![dispatch_row(anchor)], next(anchor)),
            Err(StoreError::InvalidCursor),
        ]
    };
    let mut expected = walk_requests(2, 5);
    let mut pages = Vec::from(prefix(5));
    if exhaust {
        for anchor in [6, 7, 8] {
            expected.extend(walk_requests(2, anchor));
            pages.extend(prefix(anchor));
        }
    } else {
        // The fresh walk has two pages and no match. Keeping the abandoned
        // matching row would suppress the Open even though the real queue is empty.
        pages.extend([page(vec![other(2)], next(2)), page(vec![other(3)], None)]);
        expected.extend(walk_requests(2, 2));
    }
    let script = store.arm(pages);
    let result = evaluate(&evaluator).await;
    assert_eq!(script.requests(), expected);
    if exhaust {
        assert!(
            matches!(result, Err(StoreError::InvalidCursor)),
            "{result:?}"
        );
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        assert!(store.rows().await.is_empty());
        let opened = evaluate(&evaluator).await.unwrap().unwrap();
        assert_eq!(opened.id, 1);
        assert_eq!(store.rows().await, [opened]);
    } else {
        let opened = result.unwrap().unwrap();
        assert_eq!(opened.id, 1);
        assert_eq!(store.writes.load(Ordering::SeqCst), 1);
        assert_eq!(store.rows().await, [opened]);
    }
}

macro_rules! restart_cases {
    ($module:ident, $backend:literal) => {
        mod $module {
            use super::*;

            #[tokio::test]
            async fn sight_discards_the_partial_result() {
                tokio::time::timeout(PATIENCE, sight_restarts($backend, false))
                    .await
                    .unwrap();
            }

            #[tokio::test]
            async fn sight_surfaces_restart_exhaustion() {
                tokio::time::timeout(PATIENCE, sight_restarts($backend, true))
                    .await
                    .unwrap();
            }

            #[tokio::test]
            async fn writer_discards_the_partial_result() {
                writer_restarts($backend, false).await;
            }

            #[tokio::test]
            async fn writer_surfaces_restart_exhaustion_without_writing() {
                writer_restarts($backend, true).await;
            }
        }
    };
}

restart_cases!(on_files, "file");
restart_cases!(on_sqlite, "sqlite");

/// The store's own unit, with scripted attention pages and counted writes.
struct Scripted<'a> {
    unit: &'a mut dyn UnitOfWork,
    script: Arc<Script>,
    writes: Arc<AtomicUsize>,
}

impl UnitOfWork for Scripted<'_> {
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
        self.unit.update(entity, expected)
    }
    fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<()> {
        self.unit.delete(kind, id, expected)
    }
    fn move_to_end(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record> {
        self.unit.move_to_end(kind, id, expected)
    }
}

impl AttentionWrite for Scripted<'_> {
    fn get_attention(&self, id: u64) -> Result<Option<Attention>> {
        self.unit.get_attention(id)
    }
    fn attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.script.answer(filter, after, limit)
    }
    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> Result<Attention> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.unit.open_attention(facts, at)
    }
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.unit.ack_attention(id, expected, at)
    }
    fn resolve_attention(
        &mut self,
        id: u64,
        expected: Revision,
        reason: ResolutionReason,
        at: i64,
    ) -> Result<Attention> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.unit.resolve_attention(id, expected, reason, at)
    }
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.unit.expire_attention(cutoff, limit)
    }
}

impl FinishWrite for Scripted<'_> {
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

impl EventWrite for Scripted<'_> {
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

impl ExpiryWrite for Scripted<'_> {}

impl IntentWrite for Scripted<'_> {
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

impl LeaseWrite for Scripted<'_> {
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

impl RequestKeyWrite for Scripted<'_> {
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

impl RetryWrite for Scripted<'_> {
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
