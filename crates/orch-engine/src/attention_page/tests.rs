use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use orch_core::store::attention::{Attention, AttentionFacts, ResolutionReason};
use orch_core::store::fake::FakeStorage;
use orch_core::store::{Caller, Lane, Principal, Revision, Storage, StorageExt};

use super::*;

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

async fn seed(storage: &FakeStorage, project: &str, strands: usize) {
    storage
        .transaction(caller(project), Lane::Entities, move |unit| {
            unit.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: 0,
                },
                0,
            )?;
            for index in 0..strands {
                unit.open_attention(
                    &AttentionFacts::StrandedLease {
                        run: format!("run_{index}"),
                        task: "tsk_fixture".into(),
                        lineage: "0123456789abcdef0123456789abcdef".into(),
                        epoch: 1,
                        task_in_progress: true,
                        agent_busy: false,
                    },
                    0,
                )?;
            }
            Ok(())
        })
        .await
        .expect("valid fixture rows");
}

async fn resolve_dispatch(storage: &FakeStorage) -> Result<()> {
    storage
        .transaction(caller("p1"), Lane::Entities, |unit| {
            let row = unit.get_attention(1)?.expect("seeded dispatch row");
            unit.resolve_attention(row.id, row.revision, ResolutionReason::DispatchEnabled, 1)?;
            Ok(())
        })
        .await
}

fn ids(page: &AttentionPage) -> Vec<u64> {
    page.items.iter().map(|row| row.id).collect()
}

struct ObservedSnapshot<'a> {
    snapshot: &'a dyn ReadSnapshot,
    reads: AtomicUsize,
    resolve_after_first: Option<&'a FakeStorage>,
    fail_on_read: Option<usize>,
}

#[async_trait]
impl AttentionRead for ObservedSnapshot<'_> {
    async fn read_attention(&self, id: u64) -> Result<Option<Attention>> {
        self.snapshot.read_attention(id).await
    }

    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        let read = self.reads.fetch_add(1, Ordering::Relaxed) + 1;
        if self.fail_on_read == Some(read) {
            return Err(StoreError::CounterExhausted);
        }
        let page = self
            .snapshot
            .read_attention_page(filter, after, limit)
            .await?;
        if read == 1
            && let Some(storage) = self.resolve_after_first
        {
            resolve_dispatch(storage).await?;
        }
        Ok(page)
    }
}

#[tokio::test]
async fn no_count_reads_only_the_requested_page() {
    let storage = FakeStorage::default();
    seed(&storage, "p1", 2).await;
    let snapshot = storage.read(caller("p1")).await.unwrap();
    let observed = ObservedSnapshot {
        snapshot: &*snapshot,
        reads: AtomicUsize::new(0),
        resolve_after_first: None,
        fail_on_read: Some(2),
    };

    let result = read_page(&observed, "p1", AttentionFilter::Open, None, 1, false)
        .await
        .unwrap();
    assert_eq!(ids(&result.page), [1]);
    assert!(result.page.next.is_some());
    assert_eq!(result.total, None);
    assert_eq!(observed.reads.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn resumed_page_counts_its_filter_in_the_same_snapshot_after_a_write() {
    let storage = FakeStorage::default();
    seed(&storage, "p1", 2).await;
    let snapshot = storage.read(caller("p1")).await.unwrap();
    let observed = ObservedSnapshot {
        snapshot: &*snapshot,
        reads: AtomicUsize::new(0),
        resolve_after_first: Some(&storage),
        fail_on_read: None,
    };
    let after = AttentionCursor::after("p1", AttentionFilter::Open, 1);

    let result = read_page(
        &observed,
        "p1",
        AttentionFilter::Open,
        Some(&after),
        1,
        true,
    )
    .await
    .unwrap();
    assert_eq!(ids(&result.page), [2]);
    assert_eq!(result.total, Some(3));
    assert_eq!(observed.reads.load(Ordering::Relaxed), 2);

    let fresh = storage.read(caller("p1")).await.unwrap();
    let result = execute(&*fresh, AttentionFilter::Open, Some(&after), 1, true)
        .await
        .unwrap();
    assert_eq!(ids(&result.page), [2]);
    assert_eq!(result.total, Some(2));
}

#[tokio::test]
async fn a_count_read_error_refuses_the_whole_response() {
    let storage = FakeStorage::default();
    seed(&storage, "p1", 2).await;
    let snapshot = storage.read(caller("p1")).await.unwrap();
    let observed = ObservedSnapshot {
        snapshot: &*snapshot,
        reads: AtomicUsize::new(0),
        resolve_after_first: None,
        fail_on_read: Some(2),
    };

    assert!(matches!(
        read_page(&observed, "p1", AttentionFilter::Open, None, 1, true).await,
        Err(StoreError::CounterExhausted)
    ));
}

#[tokio::test]
async fn wrong_project_filter_and_invalid_anchors_are_refused() {
    let storage = FakeStorage::default();
    seed(&storage, "p1", 2).await;
    seed(&storage, "p2", 1).await;
    let p1 = storage.read(caller("p1")).await.unwrap();
    let p2 = storage.read(caller("p2")).await.unwrap();
    let first = execute(&*p1, AttentionFilter::Open, None, 1, true)
        .await
        .unwrap();
    let next = first.page.next.as_ref().unwrap();
    assert!(matches!(
        execute(&*p2, AttentionFilter::Open, Some(next), 1, true).await,
        Err(StoreError::InvalidCursor)
    ));
    for filter in [AttentionFilter::All, AttentionFilter::Resolved] {
        assert!(matches!(
            execute(&*p1, filter, Some(next), 1, true).await,
            Err(StoreError::InvalidCursor)
        ));
    }
    for id in [0, i64::MAX as u64 + 1, u64::MAX] {
        let invalid = AttentionCursor::after("p1", AttentionFilter::Open, id);
        assert!(matches!(
            execute(&*p1, AttentionFilter::Open, Some(&invalid), 1, true).await,
            Err(StoreError::InvalidCursor)
        ));
    }

    let other = execute(&*p2, AttentionFilter::Open, None, 3, true)
        .await
        .unwrap();
    assert_eq!(ids(&other.page), [1, 2]);
    assert_eq!(other.total, Some(2));
    assert_eq!(first.total, Some(3));
}

#[tokio::test]
async fn walk_keeps_id_order_and_totals_at_the_page_limits() {
    let storage = FakeStorage::default();
    seed(&storage, "p1", MAX_ATTENTION_PAGE + 1).await;
    let snapshot = storage.read(caller("p1")).await.unwrap();
    for limit in [0, MAX_ATTENTION_PAGE + 1, usize::MAX] {
        assert!(matches!(
            execute(&*snapshot, AttentionFilter::All, None, limit, true).await,
            Err(StoreError::InvalidAttention(_))
        ));
    }

    let first = execute(&*snapshot, AttentionFilter::All, None, 1, true)
        .await
        .unwrap();
    let middle = execute(
        &*snapshot,
        AttentionFilter::All,
        first.page.next.as_ref(),
        MAX_ATTENTION_PAGE,
        true,
    )
    .await
    .unwrap();
    let last = execute(
        &*snapshot,
        AttentionFilter::All,
        middle.page.next.as_ref(),
        MAX_ATTENTION_PAGE,
        true,
    )
    .await
    .unwrap();

    let all_ids = [&first, &middle, &last]
        .into_iter()
        .flat_map(|result| ids(&result.page))
        .collect::<Vec<_>>();
    let total = MAX_ATTENTION_PAGE as u64 + 2;
    assert_eq!(all_ids, (1..=total).collect::<Vec<_>>());
    assert_eq!(middle.page.items.len(), MAX_ATTENTION_PAGE);
    assert!(last.page.next.is_none());
    for result in [first, middle, last] {
        assert_eq!(result.total, Some(total));
    }
}

#[tokio::test]
async fn count_is_zero_for_an_empty_filter_and_nonzero_for_an_empty_tail() {
    let storage = FakeStorage::default();
    seed(&storage, "p1", 2).await;
    let snapshot = storage.read(caller("p1")).await.unwrap();
    let result = execute(&*snapshot, AttentionFilter::Resolved, None, 1, true)
        .await
        .unwrap();
    assert!(result.page.items.is_empty());
    assert!(result.page.next.is_none());
    assert_eq!(result.total, Some(0));

    resolve_dispatch(&storage).await.unwrap();
    let snapshot = storage.read(caller("p1")).await.unwrap();
    let result = execute(&*snapshot, AttentionFilter::Resolved, None, 1, true)
        .await
        .unwrap();
    assert_eq!(ids(&result.page), [1]);
    assert!(result.page.next.is_none());
    assert_eq!(result.total, Some(1));

    let after = AttentionCursor::after("p1", AttentionFilter::Resolved, 1);
    let result = execute(&*snapshot, AttentionFilter::Resolved, Some(&after), 1, true)
        .await
        .unwrap();
    assert!(result.page.items.is_empty());
    assert!(result.page.next.is_none());
    assert_eq!(result.total, Some(1));
}

type Request = (Option<AttentionCursor>, usize);

/// Answers with the scripted pages in order. A request past the script panics.
struct Scripted {
    pages: Mutex<VecDeque<AttentionPage>>,
    requests: Mutex<Vec<Request>>,
}

impl Scripted {
    fn new(pages: impl IntoIterator<Item = AttentionPage>) -> Self {
        Self {
            pages: Mutex::new(pages.into_iter().collect()),
            requests: Mutex::default(),
        }
    }

    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl AttentionRead for Scripted {
    async fn read_attention(&self, _id: u64) -> Result<Option<Attention>> {
        Ok(None)
    }

    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        assert_eq!(filter, AttentionFilter::Open);
        self.requests.lock().unwrap().push((after.cloned(), limit));
        let page = self.pages.lock().unwrap().pop_front();
        Ok(page.expect("unexpected attention page request: script exhausted"))
    }
}

fn page(ids: impl IntoIterator<Item = u64>, next: Option<AttentionCursor>) -> AttentionPage {
    let items = ids
        .into_iter()
        .map(|id| Attention {
            id,
            facts: AttentionFacts::DispatchOffWithWork {
                waiting_tasks: 1,
                oldest_waiting_at: 0,
            },
            opened_at: 0,
            acknowledgement: None,
            resolution: None,
            revision: Revision::ONE,
        })
        .collect();
    AttentionPage { items, next }
}

fn at(id: u64) -> AttentionCursor {
    AttentionCursor::after("p1", AttentionFilter::Open, id)
}

/// Pages that break progress after the anchor `last`, whatever the page limit.
fn faulty_pages(last: u64, limit: usize) -> Vec<(&'static str, AttentionPage)> {
    let (a, b) = (last + 1, last + 2);
    let other_project = AttentionCursor::after("p2", AttentionFilter::Open, a);
    let other_filter = AttentionCursor::after("p1", AttentionFilter::All, a);
    vec![
        ("over limit", page(a..=a + limit as u64, None)),
        ("empty continuing", page([], Some(at(a)))),
        ("empty continuing at the anchor", page([], Some(at(last)))),
        ("repeated id", page([a, a], None)),
        ("descending ids", page([b, a], None)),
        ("id not past the anchor", page([last], None)),
        ("next behind the last item", page([b], Some(at(a)))),
        ("next ahead of the last item", page([a], Some(at(b)))),
        ("next of another project", page([a], Some(other_project))),
        ("next of another filter", page([a], Some(other_filter))),
    ]
}

/// The read is refused at the last scripted bad page. The page behind it in the
/// script, which would end a walk, is never asked for.
async fn assert_refused(
    case: &str,
    pages: Vec<AttentionPage>,
    after: Option<u64>,
    limit: usize,
    with_count: bool,
) {
    let reads = pages.len();
    let source = Scripted::new(pages.into_iter().chain([page([], None)]));
    let after = after.map(at);

    let result = read_page(
        &source,
        "p1",
        AttentionFilter::Open,
        after.as_ref(),
        limit,
        with_count,
    )
    .await;

    assert!(
        matches!(result, Err(StoreError::InvalidCursor)),
        "{case}, after {after:?}, count {with_count}: accepted"
    );
    assert_eq!(source.requests().len(), reads, "{case}: extra reads");
}

#[tokio::test]
async fn a_faulty_requested_page_is_refused_before_another_read() {
    for after in [None, Some(4)] {
        for with_count in [false, true] {
            for (case, bad) in faulty_pages(after.unwrap_or(0), 2) {
                assert_refused(case, vec![bad], after, 2, with_count).await;
            }
        }
    }
}

#[tokio::test]
async fn a_faulty_later_count_page_gives_no_total() {
    // The requested first page starts the count.
    for (case, bad) in faulty_pages(1, MAX_ATTENTION_PAGE) {
        let pages = vec![page([1], Some(at(1))), bad];
        assert_refused(case, pages, None, 1, true).await;
    }
    // A resumed page counts from a first page of its own, then walks on.
    for (case, bad) in faulty_pages(1, MAX_ATTENTION_PAGE) {
        let pages = vec![page([5], None), page([1], Some(at(1))), bad];
        assert_refused(case, pages, Some(4), 1, true).await;
    }
    // A store hands out a cursor only after seeing a row past the page, in the
    // same snapshot, so the page it leads to cannot be empty.
    let pages = vec![page([1], Some(at(1))), page([], None)];
    assert_refused("first page then nothing", pages, None, 1, true).await;
    let pages = vec![page([5], None), page([1], Some(at(1))), page([], None)];
    assert_refused("count page then nothing", pages, Some(4), 1, true).await;
}

#[tokio::test]
async fn a_faulty_first_count_page_gives_no_total() {
    for (case, bad) in faulty_pages(0, MAX_ATTENTION_PAGE) {
        // No id is below the start of the list except zero, which this covers.
        let pages = vec![page([5], None), bad];
        assert_refused(case, pages, Some(4), 1, true).await;
    }
}

#[tokio::test]
async fn an_empty_resumed_page_keeps_the_total_of_an_advancing_walk() {
    let script = || [page([], None), page([2, 5], Some(at(5))), page([9], None)];
    let after = at(9);

    let source = Scripted::new(script());
    let result = read_page(&source, "p1", AttentionFilter::Open, Some(&after), 1, true)
        .await
        .unwrap();
    assert!(result.page.items.is_empty());
    assert!(result.page.next.is_none());
    assert_eq!(result.total, Some(3));
    assert_eq!(
        source.requests(),
        [
            (Some(after.clone()), 1),
            (None, MAX_ATTENTION_PAGE),
            (Some(at(5)), MAX_ATTENTION_PAGE),
        ]
    );

    let source = Scripted::new(script());
    let result = read_page(&source, "p1", AttentionFilter::Open, Some(&after), 1, false)
        .await
        .unwrap();
    assert!(result.page.items.is_empty());
    assert_eq!(result.total, None);
    assert_eq!(source.requests(), [(Some(after), 1)]);
}
