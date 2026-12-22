//! The T15 expiry roster (OD-1) over the real SQLite adapter, seen through a
//! probe that counts snapshots, page reads and writes.

use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::store::attention::{
    Attention, AttentionCursor, AttentionFilter, AttentionPage, AttentionRead,
};
use orch_core::store::events::{EventGap, EventRead, SequencedEvent};
use orch_core::store::fake::FakeStorage;
use orch_core::store::finish::{FinishRead, ProjectTotals, RunResult};
use orch_core::store::intents::{Intent, IntentRead};
use orch_core::store::leases::{
    ClaimOutcome, Lease, LeaseRead, MAX_EXPIRY_ROSTER, MAX_LEASE_PAGE, NewLease,
};
use orch_core::store::retries::stream::{
    self, RetryStreamError, RetryTextPage, RetryTextRead, RetryTextSink,
};
use orch_core::store::retries::{Retry, RetryCursor, RetryPage, RetryRead};
use orch_core::store::{
    Caller, CommitEvidence, EntityKind, Filter, Lane, Page, PageRequest, Principal, ReadSnapshot,
    Record, Result, Storage, StorageExt, StoreError, UnitOfWork, WriteWork,
};
use orch_core::test_support::assert_hermetic;
use orch_core::{Error, RunUsage};
use orch_engine::maintenance::roster::{RosterError, capture};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use tokio_util::sync::CancellationToken;

const P: &str = "p";

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

/// What captures have asked of the storage since the last [`Probe::take`].
#[derive(Default)]
struct Seen {
    opened: usize,
    /// Snapshots not yet dropped.
    held: usize,
    writes: usize,
    /// One per page read: the cursor, the limit and the rows answered.
    pages: Vec<(Option<String>, usize, usize)>,
    fail_open: bool,
    /// This page read, counted from 1, fails.
    fail_page: Option<usize>,
    /// Committed once, after the next page has been answered.
    between: Option<WriteWork>,
    /// Waited out once, after the next page has been answered.
    stall: Option<Duration>,
}

impl Seen {
    fn rows(&self) -> Vec<usize> {
        self.pages.iter().map(|page| page.2).collect()
    }
}

#[derive(Clone)]
struct Probe {
    inner: Arc<SqliteStorage>,
    seen: Arc<Mutex<Seen>>,
}

impl Probe {
    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }

    fn take(&self) -> Seen {
        std::mem::take(&mut *self.seen())
    }
}

/// A probe over a fresh database. Seeding and checking go to `probe.inner`, so
/// only what `capture` does is counted.
struct Store {
    probe: Probe,
    _root: tempfile::TempDir,
}

impl Store {
    fn open() -> Self {
        Self::open_with(StorageOptions::default())
    }

    fn open_with(options: StorageOptions) -> Self {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let inner = SqliteStorage::open(Arc::new(data), options).unwrap();
        Self {
            probe: Probe {
                inner: Arc::new(inner),
                seen: Arc::default(),
            },
            _root: root,
        }
    }

    /// Tasks `t00000` upwards, each claimed by its own agent and run.
    async fn claim(&self, project: &str, numbers: Range<usize>) {
        let numbers: Vec<usize> = numbers.collect();
        for chunk in numbers.chunks(256) {
            let chunk = chunk.to_vec();
            self.probe
                .inner
                .transaction(owner(project), Lane::Claims, move |unit| {
                    for n in chunk {
                        grant(unit, &format!("t{n:05}"), "first")?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }
    }

    async fn stored(&self) -> Vec<Lease> {
        let snapshot = self.probe.inner.read(owner(P)).await.unwrap();
        snapshot.read_leases().await.unwrap()
    }
}

fn grant(unit: &mut dyn UnitOfWork, task: &str, run: &str) -> Result<()> {
    let new = NewLease {
        task: task.into(),
        agent: format!("agent-{task}"),
        run: format!("{run}-{task}"),
    };
    assert!(matches!(
        unit.claim_lease(&new, 0)?,
        ClaimOutcome::Granted(_)
    ));
    Ok(())
}

fn tasks(leases: &[Lease]) -> Vec<&str> {
    leases.iter().map(|lease| lease.task.as_str()).collect()
}

#[tokio::test]
async fn a_roster_is_the_projects_leases_of_one_snapshot_in_task_order() {
    let store = Store::open();
    let probe = &store.probe;
    assert_eq!(capture(probe, owner(P)).await.unwrap(), Vec::new());
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    assert_eq!(seen.pages, [(None, 256, 0)]);

    // Long past due, as claimed at time 0, and one not due until far ahead.
    store.claim(P, 0..3).await;
    store.claim("other", 3..5).await;
    probe
        .inner
        .transaction(owner(P), Lane::Claims, |unit| {
            let new = NewLease {
                task: "later".into(),
                agent: "agent-later".into(),
                run: "run-later".into(),
            };
            unit.claim_lease(&new, 4_000_000_000_000)?;
            Ok(())
        })
        .await
        .unwrap();
    let roster = capture(probe, owner(P)).await.unwrap();
    assert_eq!(tasks(&roster), ["later", "t00000", "t00001", "t00002"]);
    assert_eq!(roster, store.stored().await);
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    assert_eq!(seen.pages, [(None, 256, 4)]);
}

#[tokio::test]
async fn the_cap_admits_4096_leases_and_the_17th_read_refuses_4097() {
    assert_eq!((MAX_LEASE_PAGE, MAX_EXPIRY_ROSTER), (256, 4_096));
    let store = Store::open();
    let probe = &store.probe;
    let full_pages = |count| vec![256_usize; count];

    store.claim(P, 0..4_095).await;
    let roster = capture(probe, owner(P)).await.unwrap();
    assert_eq!(roster.len(), 4_095);
    assert_eq!(roster, store.stored().await);
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    assert_eq!(seen.rows(), [full_pages(15), vec![255]].concat());

    store.claim(P, 4_095..4_096).await;
    let roster = capture(probe, owner(P)).await.unwrap();
    assert_eq!(roster.len(), 4_096);
    assert_eq!(roster, store.stored().await);
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    // The 17th read finds the end.
    assert_eq!(seen.rows(), [full_pages(16), vec![0]].concat());
    for (i, (after, limit, _)) in seen.pages.iter().enumerate() {
        let cursor = (i > 0).then(|| roster[256 * i - 1].task.clone());
        assert_eq!((after, *limit), (&cursor, 256), "read {}", i + 1);
    }

    store.claim(P, 4_096..4_097).await;
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let refused = {
        let _logs = tracing::subscriber::set_default(Warnings(warnings.clone()));
        capture(probe, owner(P)).await
    };
    assert!(matches!(refused, Err(RosterError::OverCap)), "{refused:?}");
    assert_eq!(*warnings.lock().unwrap(), ["expiry roster over cap"]);
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    // The 17th read finds one more.
    assert_eq!(seen.rows(), [full_pages(16), vec![1]].concat());

    // The excess persists, so the next pass is refused too.
    let again = capture(probe, owner(P)).await;
    assert!(matches!(again, Err(RosterError::OverCap)), "{again:?}");
    assert_eq!(probe.take().writes, 0);
    assert_eq!(store.stored().await.len(), 4_097);
}

#[tokio::test]
async fn a_failed_read_discards_the_partial_roster_and_releases_the_snapshot() {
    let store = Store::open();
    let probe = &store.probe;
    store.claim(P, 0..600).await;
    // The first page, a middle one and the last, short one.
    for failing in 1..=3 {
        probe.seen().fail_page = Some(failing);
        let refused = capture(probe, owner(P)).await;
        assert!(
            matches!(refused, Err(RosterError::Store(StoreError::Backend(_)))),
            "page {failing}: {refused:?}"
        );
        let seen = probe.take();
        assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
        assert_eq!(seen.pages.len(), failing);
    }

    probe.seen().fail_open = true;
    let refused = capture(probe, owner(P)).await;
    assert!(
        matches!(refused, Err(RosterError::Store(StoreError::Backend(_)))),
        "{refused:?}"
    );
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    assert!(seen.pages.is_empty());

    assert_eq!(capture(probe, owner(P)).await.unwrap().len(), 600);
}

/// The adapter's own idle bound (R25) ends the snapshot, not a scripted error.
#[tokio::test]
async fn an_expired_snapshot_discards_the_partial_roster() {
    let store = Store::open_with(StorageOptions {
        snapshot_idle: Duration::from_secs(1),
        ..StorageOptions::default()
    });
    let probe = &store.probe;
    store.claim(P, 0..600).await;
    probe.seen().stall = Some(Duration::from_secs(2));
    let refused = capture(probe, owner(P)).await;
    assert!(
        format!("{refused:?}").contains("snapshot_expired"),
        "{refused:?}"
    );
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    assert_eq!(seen.rows(), [256, 0]);

    assert_eq!(capture(probe, owner(P)).await.unwrap().len(), 600);
}

#[tokio::test]
async fn the_fake_can_supply_a_roster_across_pages() {
    let storage = FakeStorage::default();
    storage
        .transaction(owner(P), Lane::Claims, |unit| {
            for n in (0..=MAX_LEASE_PAGE).rev() {
                grant(unit, &format!("t{n:05}"), "fake")?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let snapshot = storage.read(owner(P)).await.unwrap();
    let expected = snapshot.read_leases().await.unwrap();
    assert_eq!(expected.len(), MAX_LEASE_PAGE + 1);
    assert_eq!(capture(&storage, owner(P)).await.unwrap(), expected);
}

#[tokio::test]
async fn writes_between_pages_stay_out_of_the_roster_until_the_next_one() {
    let store = Store::open();
    let probe = &store.probe;
    store.claim(P, 0..600).await;
    let before = store.stored().await;
    // After the first page: a new task behind the cursor, one ahead of it, a
    // release ahead of it and a new lease on a task already leased.
    probe.seen().between = Some(Box::new(|unit: &mut dyn UnitOfWork| {
        grant(unit, "t00000a", "late")?;
        grant(unit, "t00300a", "late")?;
        for task in ["t00400", "t00500"] {
            let old = unit.get_lease(task)?.unwrap();
            unit.release_lease(task, &old.lineage, old.epoch)?;
        }
        grant(unit, "t00500", "second")
    }));
    assert_eq!(capture(probe, owner(P)).await.unwrap(), before);
    let seen = probe.take();
    assert_eq!((seen.opened, seen.held, seen.writes), (1, 0, 0));
    assert_eq!(seen.rows(), [256, 256, 88]);
    assert!(seen.between.is_none());

    let next = capture(probe, owner(P)).await.unwrap();
    assert_eq!(next, store.stored().await);
    let held = tasks(&next);
    assert!(held.contains(&"t00000a") && held.contains(&"t00300a"));
    assert!(!held.contains(&"t00400"));
    let replaced = next.iter().find(|lease| lease.task == "t00500").unwrap();
    assert_eq!(replaced.run, "second-t00500");
    assert!(!before.contains(replaced));
}

/// The message of every event, as the log would carry it.
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn failed() -> StoreError {
    StoreError::Backend(Error::other("synthetic read failure"))
}

/// What capture has no business asking for.
fn unused<T>() -> Result<T> {
    Err(StoreError::Unrepresentable)
}

#[async_trait]
impl Storage for Probe {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        {
            let mut seen = self.seen();
            seen.opened += 1;
            if std::mem::take(&mut seen.fail_open) {
                return Err(failed());
            }
        }
        let inner = self.inner.read(caller).await?;
        self.seen().held += 1;
        Ok(Box::new(Watched {
            inner,
            probe: self.clone(),
        }))
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> Result<()> {
        self.seen().writes += 1;
        unused()
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.seen().writes += 1;
        unused()
    }
}

struct Watched {
    inner: Box<dyn ReadSnapshot>,
    probe: Probe,
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.probe.seen().held -= 1;
    }
}

#[async_trait]
impl LeaseRead for Watched {
    async fn read_lease(&self, _: &str) -> Result<Option<Lease>> {
        unused()
    }
    async fn read_agent_lease(&self, _: &str) -> Result<Option<Lease>> {
        unused()
    }
    async fn read_leases(&self) -> Result<Vec<Lease>> {
        unused()
    }
    async fn read_lease_page(&self, after: Option<&str>, limit: usize) -> Result<Vec<Lease>> {
        let (read, fails) = {
            let mut seen = self.probe.seen();
            seen.pages.push((after.map(str::to_owned), limit, 0));
            let read = seen.pages.len();
            (read, seen.fail_page == Some(read))
        };
        if fails {
            return Err(failed());
        }
        let page = self.inner.read_lease_page(after, limit).await?;
        let (between, stall) = {
            let mut seen = self.probe.seen();
            seen.pages[read - 1].2 = page.len();
            (seen.between.take(), seen.stall.take())
        };
        if let Some(work) = between {
            self.probe.inner.write(owner(P), Lane::Claims, work).await?;
        }
        if let Some(stall) = stall {
            tokio::time::sleep(stall).await;
        }
        Ok(page)
    }
}

#[async_trait]
impl ReadSnapshot for Watched {
    fn caller(&self) -> &Caller {
        self.inner.caller()
    }
    async fn get(&self, _: EntityKind, _: &str) -> Result<Option<Record>> {
        unused()
    }
    async fn list(&self, _: &Filter, _: &PageRequest) -> Result<Page<Record>> {
        unused()
    }
}

impl orch_core::store::expiry::ExpiryRead for Watched {}

#[async_trait]
impl FinishRead for Watched {
    async fn read_run_usage(&self, _: &str) -> Result<Option<RunUsage>> {
        unused()
    }
    async fn read_run_result(&self, _: &str) -> Result<Option<RunResult>> {
        unused()
    }
    async fn read_totals(&self) -> Result<ProjectTotals> {
        unused()
    }
}

#[async_trait]
impl RetryRead for Watched {
    async fn read_retry(&self, _: &str) -> Result<Option<Retry>> {
        unused()
    }
    async fn read_due_retries(&self, _: i64, _: usize) -> Result<Vec<Retry>> {
        unused()
    }
    async fn read_retries(&self, _: Option<&RetryCursor>, _: usize) -> Result<RetryPage> {
        unused()
    }
}

#[async_trait]
impl RetryTextRead for Watched {
    async fn read_retry_text(
        &self,
        _: Option<&RetryCursor>,
        _: usize,
        _: Box<dyn RetryTextSink>,
        _: CancellationToken,
    ) -> stream::Result<RetryTextPage> {
        Err(RetryStreamError::Resource)
    }
}

#[async_trait]
impl AttentionRead for Watched {
    async fn read_attention(&self, _: u64) -> Result<Option<Attention>> {
        unused()
    }
    async fn read_attention_page(
        &self,
        _: AttentionFilter,
        _: Option<&AttentionCursor>,
        _: usize,
    ) -> Result<AttentionPage> {
        unused()
    }
}

#[async_trait]
impl EventRead for Watched {
    async fn read_events(&self, _: &str, _: u64, _: usize) -> Result<Vec<SequencedEvent>> {
        unused()
    }
    async fn read_events_tail(&self, _: &str, _: usize) -> Result<Vec<SequencedEvent>> {
        unused()
    }
    async fn read_event_gaps(&self, _: &str) -> Result<Vec<EventGap>> {
        unused()
    }
}

#[async_trait]
impl IntentRead for Watched {
    async fn read_intent(&self, _: u64) -> Result<Option<Intent>> {
        unused()
    }
    async fn read_pending_intents(&self, _: u64, _: usize) -> Result<Vec<Intent>> {
        unused()
    }
}
