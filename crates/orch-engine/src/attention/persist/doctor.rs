//! Doctor's reading of the open attention queue (R84, R131). Inactive: no
//! command, rendering, sampler, authorization or exit status uses it.
//!
//! A reading is of one scope in one snapshot. `disk_floor`, the only blocking
//! kind, is daemon-wide, so a project's reading never holds it: an answer about
//! the daemon reads the empty project too, in a session of its own.
//!
//! Retry deletion reports are not covered. The port has no such kind yet (#876),
//! so a reading says nothing about their count or their listing.

use std::ops::Deref;

use orch_core::store::attention::{
    AttentionCursor, AttentionFacts, AttentionFilter, AttentionRead, MAX_ATTENTION_PAGE, Severity,
};
use orch_core::store::{ReadSnapshot, Result, StoreError};

use super::progress::MAX_RESTARTS;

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
    walk(snapshot, &snapshot.caller().project, each)
        .await?
        .ok_or(StoreError::InvalidCursor)
}

/// [`read_open`] for a caller that can take another snapshot. When the store
/// loses a continuation, the scope is read again from its first page, at most
/// [`MAX_RESTARTS`] times, and then `InvalidCursor` is the answer. Every other
/// failure ends the reading at once.
///
/// `snapshot` gives each attempt an authorized snapshot of its own and that
/// snapshot's project. `each` can see items from an attempt that is later
/// abandoned. Buffer items in the listing it is given. Writes outside that
/// listing survive an abandoned attempt and may be repeated on retry.
/// Publish only the counts and listing returned by `Ok`, which come from the
/// completed attempt. A failed or dropped walk yields no listing.
pub(super) async fn read_open_with<S, T>(
    mut snapshot: impl AsyncFnMut() -> Result<(String, S)>,
    mut each: impl FnMut(&mut T, u64, &AttentionFacts),
) -> Result<(OpenItems, T)>
where
    S: Deref,
    S::Target: AttentionRead,
    T: Default,
{
    let mut attempt = 0;
    loop {
        let (project, items) = snapshot().await?;
        let mut listed = T::default();
        let found = walk(&*items, &project, |id, facts| each(&mut listed, id, facts)).await?;
        match found {
            Some(found) => return Ok((found, listed)),
            None if attempt < MAX_RESTARTS => attempt += 1,
            None => return Err(StoreError::InvalidCursor),
        }
    }
}

/// One attempt. `None` means the store refused the continuation it had handed
/// out. A first request has none to lose, and a page refused here is a fault in
/// the store, so both are errors.
async fn walk<I: AttentionRead + ?Sized>(
    items: &I,
    project: &str,
    mut each: impl FnMut(u64, &AttentionFacts),
) -> Result<Option<OpenItems>> {
    let mut found = OpenItems::default();
    let (mut last, mut after) = (0, None);
    loop {
        let page = items
            .read_attention_page(AttentionFilter::Open, after.as_ref(), MAX_ATTENTION_PAGE)
            .await;
        if after.is_some() && matches!(page, Err(StoreError::InvalidCursor)) {
            return Ok(None);
        }
        let page = page?;
        // A store hands out a cursor only after seeing an item past the page, in
        // the same snapshot. An empty page on either side of one could undercount
        // the queue or never end the walk. A page over the requested size is
        // refused whole, before any of its rows is delivered.
        if page.items.len() > MAX_ATTENTION_PAGE
            || page.items.is_empty() && (after.is_some() || page.next.is_some())
        {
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
            return Ok(Some(found));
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
    use crate::container::diagnostic_fixture::Fixture;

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
        let result = walk(source, project, |id, _| seen.push(id))
            .await
            .and_then(|found| found.ok_or(StoreError::InvalidCursor));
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

    /// [`read_open_with`] over one script shared by every snapshot it takes, and
    /// how many it took. The listing is the ids it delivered.
    async fn restarting(source: &Scripted) -> (Result<(OpenItems, Vec<u64>)>, usize) {
        let mut snapshots = 0;
        let result = read_open_with(
            async || {
                snapshots += 1;
                Ok((DAEMON.to_string(), source))
            },
            |ids: &mut Vec<u64>, id, _| ids.push(id),
        )
        .await;
        (result, snapshots)
    }

    /// An attempt that reads one item and then loses its continuation.
    fn lost_after(id: u64) -> [Result<AttentionPage>; 2] {
        [
            page(vec![row(id, data_directory())], next(DAEMON, id)),
            Err(StoreError::InvalidCursor),
        ]
    }

    fn requests_after(anchors: &[u64]) -> Vec<Request> {
        anchors
            .iter()
            .flat_map(|&id| [None, next(DAEMON, id)])
            .map(|after| (AttentionFilter::Open, after, MAX_ATTENTION_PAGE))
            .collect()
    }

    #[tokio::test]
    async fn three_lost_continuations_are_restarted_and_leave_nothing_behind() {
        let mut pages: Vec<_> = [1, 2, 3].into_iter().flat_map(lost_after).collect();
        pages.push(page(vec![row(9, workspaces("p9"))], None));
        let source = Scripted::new(pages);

        let (result, snapshots) = restarting(&source).await;

        // The three discarded attempts each saw a blocking item.
        assert_eq!(result.unwrap(), (found(1, 1), vec![9]));
        assert_eq!(snapshots, 4);
        let mut expected = requests_after(&[1, 2, 3]);
        expected.push((AttentionFilter::Open, None, MAX_ATTENTION_PAGE));
        assert_eq!(*source.requests.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn a_fourth_lost_continuation_is_the_answer() {
        let source = Scripted::new([1, 2, 3, 4].into_iter().flat_map(lost_after));

        let (result, snapshots) = restarting(&source).await;

        assert!(
            matches!(result, Err(StoreError::InvalidCursor)),
            "{result:?}"
        );
        assert_eq!(snapshots, 4);
        assert_eq!(
            *source.requests.lock().unwrap(),
            requests_after(&[1, 2, 3, 4])
        );
    }

    #[tokio::test]
    async fn a_malformed_continuation_is_the_answer_without_a_restart() {
        let cases = [
            ("repeated id", page(vec![row(2, data_directory())], None)),
            (
                "cursor off the last item",
                page(vec![row(3, workspaces("p1"))], next(DAEMON, 4)),
            ),
        ];
        for (case, second) in cases {
            // The last page is what a restarted attempt would read: publishing
            // it would call a queue clean after a blocking item was delivered.
            let source = Scripted::new([
                page(vec![row(2, data_directory())], next(DAEMON, 2)),
                second,
                page(vec![], None),
            ]);

            let (result, snapshots) = restarting(&source).await;

            assert!(
                matches!(result, Err(StoreError::InvalidCursor)),
                "{case}: {result:?}"
            );
            assert_eq!(snapshots, 1, "{case}");
            assert_eq!(source.requests.lock().unwrap().len(), 2, "{case}");
        }
    }

    #[tokio::test]
    async fn only_a_lost_continuation_is_restarted() {
        let first = || page(vec![row(2, data_directory())], next(DAEMON, 2));
        let cases = [
            (
                "first request refused",
                vec![Err(StoreError::InvalidCursor)],
            ),
            (
                "another error on a resume",
                vec![first(), Err(StoreError::CounterExhausted)],
            ),
            ("page guard", vec![first(), page(vec![], None)]),
            (
                "subject check",
                vec![first(), page(vec![row(3, dispatch_off())], None)],
            ),
        ];
        for (case, pages) in cases {
            let requests = pages.len();
            let source = Scripted::new(pages);
            let (result, snapshots) = restarting(&source).await;
            let error = result.unwrap_err();
            let expected = match case {
                "another error on a resume" => matches!(error, StoreError::CounterExhausted),
                "subject check" => matches!(error, StoreError::InvalidAttention(_)),
                _ => matches!(error, StoreError::InvalidCursor),
            };
            assert!(expected, "{case}: {error:?}");
            assert_eq!(snapshots, 1, "{case}");
            assert_eq!(source.requests.lock().unwrap().len(), requests, "{case}");
        }
    }

    #[tokio::test]
    async fn an_oversized_page_is_refused_before_delivery_and_without_restart() {
        for resume in [false, true] {
            let after = if resume { next(DAEMON, 1) } else { None };
            let first_id = if resume { 2 } else { 1 };
            // Valid ascending rows and no cursor, so only the size is wrong.
            let oversized = (first_id..=first_id + MAX_ATTENTION_PAGE as u64)
                .map(|id| row(id, workspaces(&format!("p{id}"))))
                .collect();
            let mut pages = Vec::new();
            if resume {
                pages.push(page(vec![row(1, data_directory())], after.clone()));
            }
            pages.push(page(oversized, None));
            let source = Scripted::new(pages);
            let mut snapshots = 0;
            let mut delivered = Vec::new();

            let result = read_open_with(
                async || {
                    snapshots += 1;
                    Ok((DAEMON.to_string(), &source))
                },
                // Records outside the attempt's listing, so a row handed over
                // and later discarded still shows.
                |_: &mut (), id, _| delivered.push(id),
            )
            .await;

            assert!(
                matches!(result, Err(StoreError::InvalidCursor)),
                "resume {resume}: {result:?}"
            );
            assert_eq!(snapshots, 1, "resume {resume}");
            assert_eq!(delivered, if resume { &[1][..] } else { &[] });
            let mut requests = vec![(AttentionFilter::Open, None, MAX_ATTENTION_PAGE)];
            if resume {
                requests.push((AttentionFilter::Open, after, MAX_ATTENTION_PAGE));
            }
            assert_eq!(*source.requests.lock().unwrap(), requests);
        }
    }

    #[tokio::test]
    async fn a_new_snapshot_that_fails_ends_the_restarts() {
        let source = Scripted::new(lost_after(1));
        let mut snapshots = 0;

        let result = read_open_with(
            async || {
                snapshots += 1;
                match snapshots {
                    1 => Ok((DAEMON.to_string(), &source)),
                    _ => Err(StoreError::CounterExhausted),
                }
            },
            |_: &mut (), _, _| {},
        )
        .await;

        assert!(
            matches!(result, Err(StoreError::CounterExhausted)),
            "{result:?}"
        );
        assert_eq!(snapshots, 2);
    }

    /// A real snapshot read one item at a time, which can lose a continuation.
    struct ShortPages {
        snapshot: Box<dyn ReadSnapshot>,
        lose_resume: bool,
    }

    #[async_trait]
    impl AttentionRead for ShortPages {
        async fn read_attention(&self, id: u64) -> Result<Option<Attention>> {
            self.snapshot.read_attention(id).await
        }

        async fn read_attention_page(
            &self,
            filter: AttentionFilter,
            after: Option<&AttentionCursor>,
            _limit: usize,
        ) -> Result<AttentionPage> {
            if after.is_some() && self.lose_resume {
                return Err(StoreError::InvalidCursor);
            }
            self.snapshot.read_attention_page(filter, after, 1).await
        }
    }

    #[tokio::test]
    async fn a_restarted_reading_answers_from_the_new_snapshot_in_both_scopes() {
        for backend in ["file", "sqlite"] {
            for (scope, facts, reason, blocking) in [
                (
                    DAEMON,
                    [data_directory(), workspaces("p1"), workspaces("p2")],
                    ResolutionReason::DiskSpaceRecovered,
                    2,
                ),
                (
                    "p1",
                    [dispatch_off(), stranded("run_1"), stranded("run_2")],
                    ResolutionReason::DispatchEnabled,
                    0,
                ),
            ] {
                let fixture = Fixture::new(backend).await;
                let store = fixture.storage.as_ref();
                let seed = facts.clone();
                store
                    .transaction(caller(scope), Lane::Entities, move |unit| {
                        for fact in &seed {
                            unit.open_attention(fact, 0)?;
                        }
                        Ok(())
                    })
                    .await
                    .unwrap();

                let mut snapshots = 0;
                let result = read_open_with(
                    async || {
                        snapshots += 1;
                        if snapshots == 2 {
                            // The abandoned attempt has already delivered item 1.
                            store
                                .transaction(caller(scope), Lane::Entities, move |unit| {
                                    let row = unit.get_attention(1)?.expect("seeded row");
                                    unit.resolve_attention(1, row.revision, reason, 1)?;
                                    Ok(())
                                })
                                .await?;
                        }
                        let snapshot = store.read(caller(scope)).await?;
                        let project = snapshot.caller().project.clone();
                        let lose_resume = snapshots == 1;
                        Ok((
                            project,
                            Box::new(ShortPages {
                                snapshot,
                                lose_resume,
                            }),
                        ))
                    },
                    |seen: &mut Vec<(u64, AttentionFacts)>, id, facts| {
                        seen.push((id, facts.clone()));
                    },
                )
                .await
                .unwrap();

                let remaining: Vec<_> = (2..).zip(facts.into_iter().skip(1)).collect();
                assert_eq!(
                    result,
                    (found(2, blocking), remaining),
                    "{backend} {scope:?}"
                );
                assert_eq!(snapshots, 2, "{backend} {scope:?}");
            }
        }
    }

    #[tokio::test]
    async fn an_abandoned_item_reaches_an_outside_sink_but_is_listed_once() {
        for backend in ["file", "sqlite"] {
            let fixture = Fixture::new(backend).await;
            let store = fixture.storage.as_ref();
            store
                .transaction(caller(DAEMON), Lane::Entities, |unit| {
                    for facts in [data_directory(), workspaces("p1"), workspaces("p2")] {
                        unit.open_attention(&facts, 0)?;
                    }
                    Ok(())
                })
                .await
                .unwrap();

            for (lose_first_resume, expected_outside, expected_snapshots) in
                [(false, &[1, 2, 3][..], 1), (true, &[1, 1, 2, 3][..], 2)]
            {
                let mut snapshots = 0;
                let mut outside = Vec::new();
                let (counts, listed) = read_open_with(
                    async || {
                        snapshots += 1;
                        let snapshot = store.read(caller(DAEMON)).await?;
                        let project = snapshot.caller().project.clone();
                        Ok((
                            project,
                            Box::new(ShortPages {
                                snapshot,
                                lose_resume: lose_first_resume && snapshots == 1,
                            }),
                        ))
                    },
                    |listed: &mut Vec<u64>, id, _| {
                        listed.push(id);
                        outside.push(id);
                    },
                )
                .await
                .unwrap();

                assert_eq!(counts, found(3, 3), "{backend}, loss={lose_first_resume}");
                assert_eq!(listed, [1, 2, 3], "{backend}, loss={lose_first_resume}");
                assert_eq!(
                    outside, expected_outside,
                    "{backend}, loss={lose_first_resume}"
                );
                assert_eq!(
                    snapshots, expected_snapshots,
                    "{backend}, loss={lose_first_resume}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_single_snapshot_that_loses_its_continuation_gives_no_reading() {
        for backend in ["file", "sqlite"] {
            let fixture = Fixture::new(backend).await;
            let store = fixture.storage.as_ref();
            store
                .transaction(caller(DAEMON), Lane::Entities, |unit| {
                    unit.open_attention(&data_directory(), 0)?;
                    unit.open_attention(&workspaces("p1"), 0)?;
                    Ok(())
                })
                .await
                .unwrap();
            let held = ShortPages {
                snapshot: store.read(caller(DAEMON)).await.unwrap(),
                lose_resume: true,
            };
            let mut delivered = Vec::new();

            let result = read_open(&held, |id, _| delivered.push(id)).await;

            assert!(
                matches!(result, Err(StoreError::InvalidCursor)),
                "{backend}: {result:?}"
            );
            assert_eq!(delivered, [1], "{backend}");
        }
    }

    // `read_open` takes a whole snapshot, so `ShortPages` hands every required
    // read to the snapshot it wraps.
    #[async_trait]
    impl ReadSnapshot for ShortPages {
        fn caller(&self) -> &Caller {
            self.snapshot.caller()
        }

        async fn get(
            &self,
            kind: orch_core::store::EntityKind,
            id: &str,
        ) -> Result<Option<orch_core::store::Record>> {
            self.snapshot.get(kind, id).await
        }

        async fn list(
            &self,
            filter: &orch_core::store::Filter,
            page: &orch_core::store::PageRequest,
        ) -> Result<orch_core::store::Page<orch_core::store::Record>> {
            self.snapshot.list(filter, page).await
        }
    }

    #[async_trait]
    impl orch_core::store::finish::FinishRead for ShortPages {
        async fn read_run_usage(&self, run: &str) -> Result<Option<orch_core::RunUsage>> {
            self.snapshot.read_run_usage(run).await
        }

        async fn read_run_result(
            &self,
            run: &str,
        ) -> Result<Option<orch_core::store::finish::RunResult>> {
            self.snapshot.read_run_result(run).await
        }

        async fn read_totals(&self) -> Result<orch_core::store::finish::ProjectTotals> {
            self.snapshot.read_totals().await
        }
    }

    #[async_trait]
    impl orch_core::store::retries::stream::RetryTextRead for ShortPages {
        async fn read_retry_text(
            &self,
            after: Option<&orch_core::store::retries::RetryCursor>,
            limit: usize,
            sink: Box<dyn orch_core::store::retries::stream::RetryTextSink>,
            cancellation: tokio_util::sync::CancellationToken,
        ) -> std::result::Result<
            orch_core::store::retries::stream::RetryTextPage,
            orch_core::store::retries::stream::RetryStreamError,
        > {
            self.snapshot
                .read_retry_text(after, limit, sink, cancellation)
                .await
        }
    }

    #[async_trait]
    impl orch_core::store::events::EventRead for ShortPages {
        async fn read_events(
            &self,
            run: &str,
            after_seq: u64,
            limit: usize,
        ) -> Result<Vec<orch_core::store::events::SequencedEvent>> {
            self.snapshot.read_events(run, after_seq, limit).await
        }

        async fn read_events_tail(
            &self,
            run: &str,
            count: usize,
        ) -> Result<Vec<orch_core::store::events::SequencedEvent>> {
            self.snapshot.read_events_tail(run, count).await
        }

        async fn read_event_gaps(
            &self,
            run: &str,
        ) -> Result<Vec<orch_core::store::events::EventGap>> {
            self.snapshot.read_event_gaps(run).await
        }
    }

    impl orch_core::store::expiry::ExpiryRead for ShortPages {}

    #[async_trait]
    impl orch_core::store::intents::IntentRead for ShortPages {
        async fn read_intent(&self, id: u64) -> Result<Option<orch_core::store::intents::Intent>> {
            self.snapshot.read_intent(id).await
        }

        async fn read_pending_intents(
            &self,
            after: u64,
            limit: usize,
        ) -> Result<Vec<orch_core::store::intents::Intent>> {
            self.snapshot.read_pending_intents(after, limit).await
        }
    }

    #[async_trait]
    impl orch_core::store::leases::LeaseRead for ShortPages {
        async fn read_lease(&self, task: &str) -> Result<Option<orch_core::store::leases::Lease>> {
            self.snapshot.read_lease(task).await
        }

        async fn read_agent_lease(
            &self,
            agent: &str,
        ) -> Result<Option<orch_core::store::leases::Lease>> {
            self.snapshot.read_agent_lease(agent).await
        }

        async fn read_leases(&self) -> Result<Vec<orch_core::store::leases::Lease>> {
            self.snapshot.read_leases().await
        }
    }

    #[async_trait]
    impl orch_core::store::retries::RetryRead for ShortPages {
        async fn read_retry(&self, task: &str) -> Result<Option<orch_core::store::retries::Retry>> {
            self.snapshot.read_retry(task).await
        }

        async fn read_due_retries(
            &self,
            now_ms: i64,
            limit: usize,
        ) -> Result<Vec<orch_core::store::retries::Retry>> {
            self.snapshot.read_due_retries(now_ms, limit).await
        }

        async fn read_retries(
            &self,
            after: Option<&orch_core::store::retries::RetryCursor>,
            limit: usize,
        ) -> Result<orch_core::store::retries::RetryPage> {
            self.snapshot.read_retries(after, limit).await
        }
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
