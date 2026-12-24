//! Doctor's reading of the open attention queue (R84, R131). Inactive: no
//! command, rendering, sampler, authorization or exit status uses it.
//!
//! One call reads one scope of one snapshot. `disk_floor`, the only blocking
//! kind, is daemon-wide, so a project's reading never holds it: an answer about
//! the daemon reads the empty project too, in a session of its own.
//!
//! Retry deletion reports are not covered. The port has no such kind yet (#876),
//! so a reading says nothing about their count or their listing.

use orch_core::store::attention::{
    AttentionCursor, AttentionFacts, AttentionFilter, AttentionRead, MAX_ATTENTION_PAGE, Severity,
};
use orch_core::store::{ReadSnapshot, Result, StoreError};

/// What a completed walk of one scope's open items found. It holds nothing about
/// retry deletion reports (#876).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct OpenItems {
    pub(super) open: u64,
    pub(super) blocking: u64,
}

impl OpenItems {
    /// R84: doctor fails while a blocking item is open, acknowledged or not.
    pub(super) fn blocked(self) -> bool {
        self.blocking > 0
    }
}

/// Read every open item in the scope of an already authorized snapshot, in
/// ascending id order, holding one page of them at a time.
///
/// `each` gets an item's id and its facts, checked against the scope again. It
/// may have seen some items when the walk fails or is dropped; only `Ok` means
/// it saw them all, so report nothing it saw before then.
pub(super) async fn read_open(
    snapshot: &dyn ReadSnapshot,
    each: impl FnMut(u64, &AttentionFacts),
) -> Result<OpenItems> {
    walk(snapshot, &snapshot.caller().project, each).await
}

async fn walk(
    items: &dyn AttentionRead,
    project: &str,
    mut each: impl FnMut(u64, &AttentionFacts),
) -> Result<OpenItems> {
    let mut found = OpenItems::default();
    let (mut last, mut after) = (0, None);
    loop {
        let page = items
            .read_attention_page(AttentionFilter::Open, after.as_ref(), MAX_ATTENTION_PAGE)
            .await?;
        // A store hands out a cursor only after seeing an item past the page, in
        // the same snapshot. An empty page on either side of one could undercount
        // the queue or never end the walk.
        if page.items.is_empty() && (after.is_some() || page.next.is_some()) {
            return Err(StoreError::InvalidCursor);
        }
        for row in page.items {
            if row.id <= last {
                return Err(StoreError::InvalidCursor);
            }
            last = row.id;
            row.facts.validate(project, row.opened_at)?;
            found.open += 1;
            found.blocking += u64::from(row.facts.severity() == Severity::Blocking);
            each(row.id, &row.facts);
        }
        let Some(next) = page.next else {
            return Ok(found);
        };
        // A cursor anywhere else could pass over an open item.
        if next != AttentionCursor::after(project, AttentionFilter::Open, last) {
            return Err(StoreError::InvalidCursor);
        }
        after = Some(next);
    }
}

#[cfg(test)]
mod snapshot_tests;

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use futures::FutureExt;
    use orch_core::store::attention::{Attention, AttentionPage, DiskSubject, ResolutionReason};
    use orch_core::store::fake::FakeStorage;
    use orch_core::store::{Caller, Lane, Principal, Revision, Storage, StorageExt};

    use super::*;

    /// The daemon-wide queue.
    const DAEMON: &str = "";

    fn caller(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn disk_floor(subject: DiskSubject) -> AttentionFacts {
        AttentionFacts::DiskFloor {
            subject,
            free_bytes: 1,
            floor_bytes: 2,
        }
    }

    fn data_directory() -> AttentionFacts {
        disk_floor(DiskSubject::DataDirectory)
    }

    fn workspaces(project: &str) -> AttentionFacts {
        disk_floor(DiskSubject::ProjectWorkspaces {
            project: project.into(),
        })
    }

    fn dispatch_off() -> AttentionFacts {
        AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 1,
            oldest_waiting_at: 0,
        }
    }

    fn stranded(run: &str) -> AttentionFacts {
        AttentionFacts::StrandedLease {
            run: run.into(),
            task: "tsk_1".into(),
            lineage: "0123456789abcdef0123456789abcdef".into(),
            epoch: 1,
            task_in_progress: true,
            agent_busy: false,
        }
    }

    /// Open one item per fact, in order, so ids count up from the scope's next.
    async fn open(store: &FakeStorage, project: &str, facts: Vec<AttentionFacts>) {
        store
            .transaction(caller(project), Lane::Entities, move |unit| {
                for fact in &facts {
                    unit.open_attention(fact, 0)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn acknowledge(store: &FakeStorage, project: &str, id: u64) {
        store
            .transaction(caller(project), Lane::Entities, move |unit| {
                let row = unit.get_attention(id)?.expect("seeded row");
                unit.ack_attention(id, row.revision, 1)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn resolve_disk(store: &FakeStorage, id: u64) {
        store
            .transaction(caller(DAEMON), Lane::Entities, move |unit| {
                let row = unit.get_attention(id)?.expect("seeded row");
                unit.resolve_attention(id, row.revision, ResolutionReason::DiskSpaceRecovered, 1)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// One completed reading and the items it delivered.
    async fn reading(
        store: &FakeStorage,
        project: &str,
    ) -> (OpenItems, Vec<(u64, AttentionFacts)>) {
        let snapshot = store.read(caller(project)).await.unwrap();
        let mut seen = Vec::new();
        let found = read_open(snapshot.as_ref(), |id, facts| {
            seen.push((id, facts.clone()));
        })
        .await
        .unwrap();
        (found, seen)
    }

    fn found(open: u64, blocking: u64) -> OpenItems {
        OpenItems { open, blocking }
    }

    #[tokio::test]
    async fn an_empty_queue_is_clean() {
        let store = FakeStorage::default();
        for project in [DAEMON, "p1"] {
            let (result, seen) = reading(&store, project).await;
            assert_eq!(result, found(0, 0));
            assert!(!result.blocked());
            assert_eq!(seen, []);
        }
    }

    #[tokio::test]
    async fn warnings_alone_do_not_block() {
        let store = FakeStorage::default();
        let facts = vec![dispatch_off(), stranded("run_1"), stranded("run_2")];
        open(&store, "p1", facts.clone()).await;
        acknowledge(&store, "p1", 2).await;

        let (result, seen) = reading(&store, "p1").await;
        assert_eq!(result, found(3, 0));
        assert!(!result.blocked());
        assert_eq!(seen, (1..).zip(facts).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn an_acknowledged_open_item_still_blocks() {
        let store = FakeStorage::default();
        open(&store, DAEMON, vec![data_directory()]).await;
        acknowledge(&store, DAEMON, 1).await;

        let (result, seen) = reading(&store, DAEMON).await;
        assert_eq!(result, found(1, 1));
        assert!(result.blocked());
        assert_eq!(seen, [(1, data_directory())]);
    }

    #[tokio::test]
    async fn resolved_items_are_not_read() {
        let store = FakeStorage::default();
        let facts = vec![data_directory(), workspaces("p1")];
        open(&store, DAEMON, facts).await;
        resolve_disk(&store, 1).await;
        let (result, seen) = reading(&store, DAEMON).await;
        assert_eq!(result, found(1, 1));
        assert_eq!(seen, [(2, workspaces("p1"))]);

        resolve_disk(&store, 2).await;
        let (result, seen) = reading(&store, DAEMON).await;
        assert_eq!(result, found(0, 0));
        assert!(!result.blocked());
        assert_eq!(seen, []);
    }

    #[tokio::test]
    async fn items_past_the_first_page_are_counted_in_id_order() {
        // A full last page must end the walk, and one more item must extend it.
        for total in [MAX_ATTENTION_PAGE as u64, MAX_ATTENTION_PAGE as u64 + 1] {
            let store = FakeStorage::default();
            let facts = (1..=total).map(|n| workspaces(&format!("p{n}"))).collect();
            open(&store, DAEMON, facts).await;

            let (result, seen) = reading(&store, DAEMON).await;
            assert_eq!(result, found(total, total));
            assert!(result.blocked());
            assert!(seen.iter().map(|(id, _)| *id).eq(1..=total));
            assert_eq!(seen.last().unwrap().1, workspaces(&format!("p{total}")));
        }
    }

    #[tokio::test]
    async fn each_scope_reads_only_its_own_items() {
        let store = FakeStorage::default();
        open(&store, "p1", vec![dispatch_off()]).await;
        let other = vec![stranded("run_1"), stranded("run_2")];
        open(&store, "p2", other.clone()).await;
        open(&store, DAEMON, vec![data_directory()]).await;

        let (result, seen) = reading(&store, "p1").await;
        assert_eq!(result, found(1, 0));
        assert_eq!(seen, [(1, dispatch_off())]);
        let (result, seen) = reading(&store, "p2").await;
        assert_eq!(result, found(2, 0));
        assert_eq!(seen, (1..).zip(other).collect::<Vec<_>>());
        let (result, seen) = reading(&store, DAEMON).await;
        assert_eq!(result, found(1, 1));
        assert_eq!(seen, [(1, data_directory())]);
    }

    type Request = (AttentionFilter, Option<AttentionCursor>, usize);

    enum ScriptedPage {
        Answer(Result<AttentionPage>),
        Pending,
    }

    /// Unexpected page requests panic as soon as the script is exhausted.
    struct Scripted {
        pages: Mutex<VecDeque<ScriptedPage>>,
        requests: Mutex<Vec<Request>>,
    }

    impl Scripted {
        fn new(pages: impl IntoIterator<Item = Result<AttentionPage>>) -> Self {
            Self {
                pages: Mutex::new(pages.into_iter().map(ScriptedPage::Answer).collect()),
                requests: Mutex::default(),
            }
        }

        fn then_pending(mut self) -> Self {
            self.pages
                .get_mut()
                .unwrap()
                .push_back(ScriptedPage::Pending);
            self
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
            self.requests
                .lock()
                .unwrap()
                .push((filter, after.cloned(), limit));
            let page = self.pages.lock().unwrap().pop_front();
            match page {
                Some(ScriptedPage::Answer(page)) => page,
                Some(ScriptedPage::Pending) => std::future::pending().await,
                None => panic!("unexpected attention page request: script exhausted"),
            }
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

    fn page(rows: Vec<Attention>, next: Option<AttentionCursor>) -> Result<AttentionPage> {
        Ok(AttentionPage { items: rows, next })
    }

    fn next(project: &str, id: u64) -> Option<AttentionCursor> {
        Some(AttentionCursor::after(project, AttentionFilter::Open, id))
    }

    /// The walk's answer and the ids it delivered before giving it.
    async fn scripted(source: &Scripted, project: &str) -> (Result<OpenItems>, Vec<u64>) {
        let mut seen = Vec::new();
        let result = walk(source, project, |id, _| seen.push(id)).await;
        (result, seen)
    }

    #[tokio::test]
    async fn each_request_resumes_after_the_last_delivered_item() {
        let source = Scripted::new([
            page(
                vec![row(2, stranded("run_1")), row(5, stranded("run_2"))],
                next("p1", 5),
            ),
            page(vec![row(9, stranded("run_3"))], None),
        ]);

        let (result, seen) = scripted(&source, "p1").await;
        assert_eq!(result.unwrap(), found(3, 0));
        assert_eq!(seen, [2, 5, 9]);
        assert_eq!(
            *source.requests.lock().unwrap(),
            [
                (AttentionFilter::Open, None, MAX_ATTENTION_PAGE),
                (AttentionFilter::Open, next("p1", 5), MAX_ATTENTION_PAGE),
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_page_gives_no_reading() {
        let source = Scripted::new([Err(StoreError::InvalidCursor)]);
        let (result, seen) = scripted(&source, DAEMON).await;
        assert!(matches!(result, Err(StoreError::InvalidCursor)));
        assert_eq!(seen, [] as [u64; 0]);

        for failure in [StoreError::InvalidCursor, StoreError::CounterExhausted] {
            let expected = failure.to_string();
            let source = Scripted::new([
                page(vec![row(1, data_directory())], next(DAEMON, 1)),
                Err(failure),
            ]);
            let (result, seen) = scripted(&source, DAEMON).await;
            assert_eq!(result.unwrap_err().to_string(), expected);
            assert_eq!(seen, [1]);
        }
    }

    #[tokio::test]
    async fn a_page_that_could_skip_or_repeat_items_gives_no_reading() {
        let item = |id| row(id, stranded(&format!("run_{id}")));
        let end = || page(vec![], None);
        let resolved_cursor = AttentionCursor::after("p1", AttentionFilter::Resolved, 2);
        let cases = [
            (
                "cursor ahead",
                vec![page(vec![item(2)], next("p1", 3)), end()],
            ),
            (
                "cursor behind",
                vec![page(vec![item(2)], next("p1", 1)), end()],
            ),
            (
                "other project",
                vec![page(vec![item(2)], next("p2", 2)), end()],
            ),
            (
                "other filter",
                vec![page(vec![item(2)], Some(resolved_cursor)), end()],
            ),
            (
                "more, no items",
                vec![page(vec![], next("p1", 0)), page(vec![item(2)], None)],
            ),
            (
                "more, then no items",
                vec![
                    page(vec![item(2)], next("p1", 2)),
                    page(vec![], next("p1", 2)),
                    end(),
                ],
            ),
            (
                "repeated page",
                vec![
                    page(vec![item(2)], next("p1", 2)),
                    page(vec![item(2)], None),
                ],
            ),
            ("descending ids", vec![page(vec![item(2), item(1)], None)]),
            ("id zero", vec![page(vec![item(0)], None)]),
        ];
        for (case, pages) in cases {
            let (result, _) = scripted(&Scripted::new(pages), "p1").await;
            assert!(
                matches!(result, Err(StoreError::InvalidCursor)),
                "{case}: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_empty_page_after_a_cursor_gives_no_reading() {
        let source = Scripted::new([
            page(vec![row(2, stranded("run_2"))], next("p1", 2)),
            page(vec![], None),
        ]);

        let (result, seen) = scripted(&source, "p1").await;
        assert!(
            matches!(result, Err(StoreError::InvalidCursor)),
            "{result:?}"
        );
        assert_eq!(seen, [2]);
        assert_eq!(source.requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn an_item_that_fails_its_subject_check_is_never_delivered() {
        for (project, facts) in [
            (DAEMON, dispatch_off()),
            (DAEMON, stranded("run_1")),
            (DAEMON, workspaces("p1\n$(canary)")),
            ("p1", data_directory()),
            ("p1", stranded("../run")),
        ] {
            let source = Scripted::new([page(vec![row(1, facts.clone())], None)]);
            let (result, seen) = scripted(&source, project).await;
            assert!(
                matches!(result, Err(StoreError::InvalidAttention(_))),
                "{facts:?}: {result:?}"
            );
            assert_eq!(seen, [] as [u64; 0], "{facts:?}");
        }
    }

    #[test]
    #[should_panic(expected = "unexpected attention page request: script exhausted")]
    fn an_unscripted_page_request_panics_on_the_first_poll() {
        let source = Scripted::new([page(vec![row(1, stranded("run_1"))], next("p1", 1))]);

        // A pending response returns from this poll and fails the panic assertion.
        let _ = scripted(&source, "p1").now_or_never();
    }

    #[tokio::test]
    async fn an_interrupted_walk_gives_no_reading() {
        let source =
            Scripted::new([page(vec![row(1, stranded("run_1"))], next("p1", 1))]).then_pending();
        let mut seen = Vec::new();

        // One poll delivers the first page and stops at the unanswered second;
        // dropping the walk there is the interruption.
        let answered = walk(&source, "p1", |id, _| seen.push(id)).now_or_never();

        assert!(answered.is_none(), "{answered:?}");
        assert_eq!(seen, [1]);
        assert_eq!(source.requests.lock().unwrap().len(), 2);
    }
}
