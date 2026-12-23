//! The attention decisions applied to the stored queue (R82, R83, #206), over
//! the file reference and SQLite. Rows are read back through the storage port.

use std::num::NonZeroU64;
use std::sync::Arc;

use async_trait::async_trait;
use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE, ResolutionReason,
};
use orch_core::store::{
    Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Result, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_core::test_support::assert_hermetic;
use orch_engine::attention::{WaitingWork, persist};
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use tempfile::TempDir;
use tokio::sync::Semaphore;

/// Late enough that dispatch work waiting since zero is past its ten minutes.
const T: i64 = 1_000_000;
const GIB: u64 = 1 << 30;
const PROJECT: &str = "p1";
/// Bounds a wait on the test's own signals, never a delay it relies on.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

enum Backend {
    File(FileStorage),
    Sqlite(SqliteStorage),
}

struct Store {
    root: TempDir,
    backend: Backend,
}

fn open_sqlite(root: &std::path::Path) -> SqliteStorage {
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

impl Store {
    fn new(sqlite: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let backend = match sqlite {
            true => Backend::Sqlite(open_sqlite(root.path())),
            false => Backend::File(FileStorage::new(root.path())),
        };
        Self { root, backend }
    }

    fn port(&self) -> &dyn Storage {
        match &self.backend {
            Backend::File(s) => s,
            Backend::Sqlite(s) => s,
        }
    }

    /// Drop every handle, then open the same directory again.
    async fn reopen(self) -> Self {
        let Self { root, backend } = self;
        let backend = match backend {
            Backend::File(old) => {
                drop(old);
                Backend::File(FileStorage::new(root.path()))
            }
            Backend::Sqlite(old) => {
                old.close().await.unwrap();
                drop(old);
                Backend::Sqlite(open_sqlite(root.path()))
            }
        };
        Self { root, backend }
    }
}

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            #[tokio::test]
            async fn on_files() {
                super::$scenario(super::Store::new(false)).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                super::$scenario(super::Store::new(true)).await;
            }
        }
    )+};
}

on_both_stores!(
    each_kind_opens_once_resolves_once_and_recurs,
    only_the_evaluated_disk_subject_changes,
    projects_and_the_daemon_scope_are_separate,
    an_acknowledgement_survives_later_evaluations,
    a_time_before_the_last_transition_is_refused_and_recovers_later,
    a_clock_step_back_does_not_block_a_recurrence,
    an_acknowledgement_that_wins_the_race_is_kept,
    a_resolution_that_wins_the_race_refuses_the_stale_acknowledgement,
    a_stale_observation_cannot_resolve_a_replacement,
    earlier_observation_cannot_resolve_a_replacement_with_equal_time,
    earlier_observation_cannot_resolve_a_replacement_after_clock_rollback,
    delayed_duplicate_open_cannot_reopen_a_resolved_condition,
    delayed_first_open_cannot_follow_a_recovery,
    acknowledging_a_resolved_item_does_not_block_a_recurrence,
    two_evaluations_of_one_condition_open_one_item,
    the_dispatch_item_is_found_past_the_first_page,
);

fn principal() -> Principal {
    Principal::Owner {
        identity: "synthetic".into(),
    }
}

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: principal(),
    }
}

/// A 100 GiB filesystem: its floor is 5 GiB and it recovers above 6 GiB.
fn space(available_gib: u64) -> FilesystemSpace {
    FilesystemSpace {
        available_bytes: available_gib * GIB,
        total_bytes: 100 * GIB,
    }
}

fn waiting(tasks: u64) -> Option<WaitingWork> {
    Some(WaitingWork {
        tasks: NonZeroU64::new(tasks).unwrap(),
        oldest_waiting_at: 0,
    })
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Disk,
    Dispatch,
}

const KINDS: [Kind; 2] = [Kind::Disk, Kind::Dispatch];

impl Kind {
    fn scope(self) -> &'static str {
        match self {
            Self::Disk => "",
            Self::Dispatch => PROJECT,
        }
    }

    /// What an evaluator reads before it observes the condition.
    async fn sight(self, storage: &dyn Storage) -> Result<Sighting> {
        match self {
            Self::Disk => {
                persist::sight_disk_floor(storage, principal(), DiskSubject::DataDirectory)
                    .await
                    .map(Sighting::Disk)
            }
            Self::Dispatch => persist::sight_dispatch_off(storage, caller(PROJECT))
                .await
                .map(Sighting::Dispatch),
        }
    }

    /// Evaluate with the condition present (`true`) or gone, observed at `at`.
    async fn evaluate(
        self,
        storage: &dyn Storage,
        present: bool,
        at: i64,
    ) -> Result<Option<Attention>> {
        let seen = self.sight(storage).await?;
        seen.apply(storage, present, at).await
    }

    fn recovery(self) -> ResolutionReason {
        match self {
            Self::Disk => ResolutionReason::DiskSpaceRecovered,
            Self::Dispatch => ResolutionReason::DispatchEnabled,
        }
    }
}

enum Sighting {
    Disk(persist::DiskSighting),
    Dispatch(persist::DispatchSighting),
}

impl Sighting {
    async fn apply(
        self,
        storage: &dyn Storage,
        present: bool,
        at: i64,
    ) -> Result<Option<Attention>> {
        match self {
            Self::Disk(seen) => {
                let space = space(if present { 1 } else { 50 });
                persist::disk_floor(storage, seen, space, at).await
            }
            Self::Dispatch(seen) => {
                persist::dispatch_off(storage, seen, !present, waiting(2), at).await
            }
        }
    }
}

/// One disk evaluation with nothing between its sighting and its write.
async fn disk(
    storage: &dyn Storage,
    subject: DiskSubject,
    space: FilesystemSpace,
    at: i64,
) -> Result<Option<Attention>> {
    let seen = persist::sight_disk_floor(storage, principal(), subject).await?;
    persist::disk_floor(storage, seen, space, at).await
}

/// The same for dispatch.
async fn dispatch(
    storage: &dyn Storage,
    project: &str,
    enabled: bool,
    work: Option<WaitingWork>,
    at: i64,
) -> Result<Option<Attention>> {
    let seen = persist::sight_dispatch_off(storage, caller(project)).await?;
    persist::dispatch_off(storage, seen, enabled, work, at).await
}

fn refused_out_of_date(result: &Result<Option<Attention>>) {
    assert!(
        matches!(result, Err(StoreError::InvalidAttention(m)) if m == "observation is out of date"),
        "{result:?}"
    );
}

fn refused_replaced(result: &Result<Option<Attention>>, seen: &Attention) {
    assert!(
        matches!(
            result,
            Err(StoreError::StaleAttentionRevision { id, expected, actual })
                if *id == seen.id && *expected == seen.revision && *actual != Some(seen.revision)
        ),
        "{result:?}"
    );
}

async fn rows(storage: &dyn Storage, project: &str) -> Vec<Attention> {
    let snapshot = storage.read(caller(project)).await.unwrap();
    let page = snapshot
        .read_attention_page(AttentionFilter::All, None, MAX_ATTENTION_PAGE)
        .await
        .unwrap();
    assert!(page.next.is_none());
    page.items
}

/// The owner's acknowledgement, on the revision the owner saw.
async fn acknowledge(
    storage: &dyn Storage,
    seen: &Attention,
    project: &str,
    at: i64,
) -> Result<Attention> {
    let (id, revision) = (seen.id, seen.revision);
    storage
        .transaction(caller(project), Lane::Entities, move |unit| {
            unit.ack_attention(id, revision, at)
        })
        .await
}

fn refused_backwards(result: Result<Option<Attention>>) {
    assert!(
        matches!(&result, Err(StoreError::InvalidAttention(m)) if m == "transition time moved backwards"),
        "{result:?}"
    );
}

async fn each_kind_opens_once_resolves_once_and_recurs(store: Store) {
    let s = store.port();
    for kind in KINDS {
        assert_eq!(kind.evaluate(s, false, T).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![]);

        let opened = kind.evaluate(s, true, T + 100).await.unwrap().unwrap();
        assert_eq!(
            (opened.id, opened.revision.get(), opened.opened_at),
            (1, 1, T + 100)
        );
        assert_eq!(kind.evaluate(s, true, T + 200).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![opened.clone()]);

        let resolved = kind.evaluate(s, false, T + 300).await.unwrap().unwrap();
        assert_eq!((resolved.id, resolved.revision.get()), (1, 2));
        let resolution = resolved.resolution.clone().unwrap();
        assert_eq!(
            (resolution.reason, resolution.at),
            (kind.recovery(), T + 300)
        );
        assert_eq!(kind.evaluate(s, false, T + 400).await.unwrap(), None);

        let again = kind.evaluate(s, true, T + 500).await.unwrap().unwrap();
        assert_eq!(
            (again.id, again.revision.get(), again.resolution.clone()),
            (2, 1, None)
        );
        assert_eq!(rows(s, kind.scope()).await, vec![resolved, again]);
    }
    // Only the decisions' own thresholds move a row: inside the disk band the
    // open item stays, and losing the waiting work resolves the dispatch one.
    let inside = disk(s, DiskSubject::DataDirectory, space(6), T + 600);
    assert_eq!(inside.await.unwrap(), None);
    let gone = dispatch(s, PROJECT, false, None, T + 600)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        gone.resolution.map(|r| r.reason),
        Some(ResolutionReason::NoDispatchableWork)
    );
    let before = (rows(s, "").await, rows(s, PROJECT).await);
    let store = store.reopen().await;
    assert_eq!(
        (
            rows(store.port(), "").await,
            rows(store.port(), PROJECT).await
        ),
        before
    );
}

async fn only_the_evaluated_disk_subject_changes(store: Store) {
    let s = store.port();
    let subjects = [
        DiskSubject::DataDirectory,
        DiskSubject::ProjectWorkspaces {
            project: "p1".into(),
        },
        DiskSubject::ProjectWorkspaces {
            project: "p2".into(),
        },
    ];
    let mut opened = Vec::new();
    for subject in &subjects {
        let row = disk(s, subject.clone(), space(1), T).await;
        opened.push(row.unwrap().unwrap());
    }
    assert_eq!(rows(s, "").await, opened);

    let resolved = disk(s, subjects[1].clone(), space(50), T + 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved.id, opened[1].id);
    assert_eq!(
        rows(s, "").await,
        vec![opened[0].clone(), resolved, opened[2].clone()]
    );
    assert_eq!(rows(s, "p1").await, vec![]);
}

async fn projects_and_the_daemon_scope_are_separate(store: Store) {
    let s = store.port();
    let on_disk = Kind::Disk.evaluate(s, true, T).await.unwrap().unwrap();
    let mut opened = Vec::new();
    for project in ["p1", "p2"] {
        let row = dispatch(s, project, false, waiting(3), T).await;
        let row = row.unwrap().unwrap();
        assert_eq!(
            row.facts,
            AttentionFacts::DispatchOffWithWork {
                waiting_tasks: 3,
                oldest_waiting_at: 0
            }
        );
        opened.push(row);
    }
    dispatch(s, "p1", true, waiting(3), T + 1)
        .await
        .unwrap()
        .unwrap();
    let store = store.reopen().await;
    let s = store.port();
    assert_eq!(rows(s, "").await, vec![on_disk]);
    assert!(rows(s, "p1").await[0].resolution.is_some());
    assert_eq!(rows(s, "p2").await, vec![opened[1].clone()]);
}

async fn an_acknowledgement_survives_later_evaluations(mut store: Store) {
    for kind in KINDS {
        let s = store.port();
        let opened = kind.evaluate(s, true, T).await.unwrap().unwrap();
        let acked = acknowledge(s, &opened, kind.scope(), T + 1).await.unwrap();
        store = store.reopen().await;
        let s = store.port();
        assert_eq!(kind.evaluate(s, true, T + 2).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![acked.clone()]);

        let resolved = kind.evaluate(s, false, T + 3).await.unwrap().unwrap();
        assert_eq!(resolved.acknowledgement, acked.acknowledgement);
        assert_eq!(resolved.revision.get(), 3);
        // The recurrence is a new finding; nobody has seen it.
        let again = kind.evaluate(s, true, T + 4).await.unwrap().unwrap();
        assert_eq!(again.acknowledgement, None);
        assert_eq!(rows(s, kind.scope()).await, vec![resolved, again]);
    }
}

async fn a_time_before_the_last_transition_is_refused_and_recovers_later(mut store: Store) {
    // (acknowledged at, evaluation times refused, the first accepted)
    for (acked_at, refused, accepted) in [
        (None, vec![T - 1], T),
        (None, vec![T - 1], T + 1),
        (Some(T + 10), vec![T - 1, T, T + 9], T + 10),
        (Some(T + 10), vec![T + 9], T + 11),
    ] {
        for kind in KINDS {
            let s = store.port();
            let mut row = kind.evaluate(s, true, T).await.unwrap().unwrap();
            if let Some(at) = acked_at {
                row = acknowledge(s, &row, kind.scope(), at).await.unwrap();
            }
            let before = rows(s, kind.scope()).await;
            for at in &refused {
                refused_backwards(kind.evaluate(s, false, *at).await);
                assert_eq!(rows(s, kind.scope()).await, before, "{kind:?} at={at}");
            }
            store = store.reopen().await;
            let s = store.port();
            assert_eq!(rows(s, kind.scope()).await, before);

            let resolved = kind.evaluate(s, false, accepted).await.unwrap().unwrap();
            assert_eq!(resolved.id, row.id);
            assert_eq!(resolved.acknowledgement, row.acknowledgement);
            assert_eq!(resolved.resolution.map(|r| r.at), Some(accepted));
        }
    }
}

async fn a_clock_step_back_does_not_block_a_recurrence(store: Store) {
    let s = store.port();
    for kind in KINDS {
        kind.evaluate(s, true, T + 100).await.unwrap().unwrap();
        let first = kind.evaluate(s, false, T + 200).await.unwrap().unwrap();
        let again = kind.evaluate(s, true, T + 50).await.unwrap().unwrap();
        assert_eq!((again.id, again.opened_at), (2, T + 50));
        refused_backwards(kind.evaluate(s, false, T + 49).await);
        let second = kind.evaluate(s, false, T + 50).await.unwrap().unwrap();
        assert_eq!(rows(s, kind.scope()).await, vec![first, second]);
    }
}

/// Storage whose next writes wait to be released. Whatever the caller read
/// before asking to write is stale by the time the write runs.
struct Held<'a> {
    inner: &'a dyn Storage,
    arrived: Semaphore,
    release: Semaphore,
}

impl<'a> Held<'a> {
    fn new(inner: &'a dyn Storage) -> Self {
        Self {
            inner,
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }

    async fn wait_for_writes(&self, count: u32) {
        tokio::time::timeout(PATIENCE, self.arrived.acquire_many(count))
            .await
            .expect("the evaluation asked for no write")
            .unwrap()
            .forget();
    }
}

#[async_trait]
impl Storage for Held<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.arrived.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        self.inner.write(caller, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        unreachable!("an evaluation is repeated, so it needs no read-back")
    }
}

/// Run one evaluation with `meanwhile` committing before its write runs.
async fn interleaved<F: Future>(
    storage: &dyn Storage,
    kind: Kind,
    present: bool,
    at: i64,
    meanwhile: F,
) -> (Result<Option<Attention>>, F::Output) {
    let held = Held::new(storage);
    tokio::join!(kind.evaluate(&held, present, at), async {
        held.wait_for_writes(1).await;
        let output = meanwhile.await;
        held.release.add_permits(1);
        output
    })
}

async fn an_acknowledgement_that_wins_the_race_is_kept(store: Store) {
    let s = store.port();
    for kind in KINDS {
        // In the millisecond of the observation, and after it.
        for (opened_at, acked_at) in [(T, T + 10), (T + 100, T + 111)] {
            let opened = kind.evaluate(s, true, opened_at).await.unwrap().unwrap();
            let ack = acknowledge(s, &opened, kind.scope(), acked_at);
            let (stale, acked) = interleaved(s, kind, false, opened_at + 10, ack).await;
            let acked = acked.unwrap();
            refused_replaced(&stale, &opened);
            assert_eq!(rows(s, kind.scope()).await.last(), Some(&acked));

            // The next evaluation sees the acknowledgement and resolves.
            let next = kind
                .evaluate(s, false, opened_at + 60)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(next.acknowledgement, acked.acknowledgement);
            assert_eq!(next.revision.get(), 3);
        }
    }
}

async fn a_resolution_that_wins_the_race_refuses_the_stale_acknowledgement(store: Store) {
    let s = store.port();
    for kind in KINDS {
        let seen = kind.evaluate(s, true, T).await.unwrap().unwrap();
        let resolved = kind.evaluate(s, false, T + 1).await.unwrap().unwrap();
        let late = acknowledge(s, &seen, kind.scope(), T + 2).await;
        assert!(
            matches!(
                late,
                Err(StoreError::StaleAttentionRevision { id, expected, actual })
                    if id == seen.id && expected == seen.revision && actual == Some(resolved.revision)
            ),
            "{late:?}"
        );
        assert_eq!(rows(s, kind.scope()).await, vec![resolved.clone()]);

        // Acknowledging what is there now keeps the resolution.
        let acked = acknowledge(s, &resolved, kind.scope(), T + 3)
            .await
            .unwrap();
        assert_eq!(acked.resolution, resolved.resolution);
        assert_eq!(kind.evaluate(s, false, T + 4).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![acked]);
    }
}

async fn a_stale_observation_cannot_resolve_a_replacement(store: Store) {
    stale_recovery_is_refused(store, T + 30).await;
}

async fn earlier_observation_cannot_resolve_a_replacement_with_equal_time(store: Store) {
    stale_recovery_is_refused(store, T + 10).await;
}

async fn earlier_observation_cannot_resolve_a_replacement_after_clock_rollback(store: Store) {
    stale_recovery_is_refused(store, T + 5).await;
}

/// A recovery observed at `T + 10` while item 1 was open, written after item 1
/// was resolved and item 2 opened at `replaced_at`.
async fn stale_recovery_is_refused(store: Store, replaced_at: i64) {
    let s = store.port();
    for kind in KINDS {
        let original = kind.evaluate(s, true, T).await.unwrap().unwrap();
        let (stale, replacement) = interleaved(s, kind, false, T + 10, async {
            kind.evaluate(s, false, T + 10).await.unwrap().unwrap();
            kind.evaluate(s, true, replaced_at).await.unwrap().unwrap()
        })
        .await;
        refused_replaced(&stale, &original);
        let rows = rows(s, kind.scope()).await;
        assert_eq!(rows.len(), 2, "{kind:?}");
        assert_eq!(rows[1], replacement, "{kind:?}");
    }
}

/// The condition was seen present while its item was open. Writing that after
/// the recovery must not open the item again.
async fn delayed_duplicate_open_cannot_reopen_a_resolved_condition(store: Store) {
    let s = store.port();
    for kind in KINDS {
        kind.evaluate(s, true, T).await.unwrap().unwrap();
        let held = kind.sight(s).await.unwrap();
        let resolved = kind.evaluate(s, false, T + 20).await.unwrap().unwrap();
        assert_eq!(held.apply(s, true, T + 10).await.unwrap(), None, "{kind:?}");
        assert_eq!(rows(s, kind.scope()).await, vec![resolved], "{kind:?}");
    }
}

/// The observation saw no open item, but an item opened and resolved before it
/// was written. That is told by the ids, with any times.
async fn delayed_first_open_cannot_follow_a_recovery(store: Store) {
    let s = store.port();
    for kind in KINDS {
        let mut expected = Vec::new();
        // First with no history at all, then with a resolved item behind it.
        for start in [T, T + 100] {
            // Times of the delayed write: before, at and after the recovery.
            let held = [
                kind.sight(s).await.unwrap(),
                kind.sight(s).await.unwrap(),
                kind.sight(s).await.unwrap(),
            ];
            kind.evaluate(s, true, start).await.unwrap().unwrap();
            expected.push(kind.evaluate(s, false, start + 10).await.unwrap().unwrap());
            for (held, at) in held.into_iter().zip([start + 5, start + 10, start + 20]) {
                refused_out_of_date(&held.apply(s, true, at).await);
                assert_eq!(rows(s, kind.scope()).await, expected, "{kind:?} at={at}");
            }
        }
    }
}

async fn acknowledging_a_resolved_item_does_not_block_a_recurrence(store: Store) {
    let s = store.port();
    for kind in KINDS {
        kind.evaluate(s, true, T).await.unwrap().unwrap();
        let resolved = kind.evaluate(s, false, T + 1).await.unwrap().unwrap();
        let held = kind.sight(s).await.unwrap();
        acknowledge(s, &resolved, kind.scope(), T + 2)
            .await
            .unwrap();
        let again = held.apply(s, true, T + 3).await.unwrap().unwrap();
        assert_eq!(again.id, 2, "{kind:?}");
    }
}

async fn two_evaluations_of_one_condition_open_one_item(store: Store) {
    for kind in KINDS {
        let held = Held::new(store.port());
        let (first, second, ()) = tokio::join!(
            kind.evaluate(&held, true, T),
            kind.evaluate(&held, true, T),
            async {
                held.wait_for_writes(2).await;
                held.release.add_permits(2);
            }
        );
        let written = [first.unwrap(), second.unwrap()];
        assert_eq!(written.iter().flatten().count(), 1, "{written:?}");
        assert_eq!(rows(store.port(), kind.scope()).await.len(), 1);
    }
}

async fn the_dispatch_item_is_found_past_the_first_page(store: Store) {
    let s = store.port();
    s.transaction(caller(PROJECT), Lane::Maintenance, |unit| {
        for n in 0..MAX_ATTENTION_PAGE {
            unit.open_attention(
                &AttentionFacts::StrandedLease {
                    run: format!("run_{n}"),
                    task: "tsk_1".into(),
                    lineage: "0123456789abcdef0123456789abcdef".into(),
                    epoch: 1,
                    task_in_progress: true,
                    agent_busy: false,
                },
                T,
            )?;
        }
        Ok(())
    })
    .await
    .unwrap();
    let held = Kind::Dispatch.sight(s).await.unwrap();
    let opened = Kind::Dispatch.evaluate(s, true, T).await.unwrap().unwrap();
    assert_eq!(opened.id, MAX_ATTENTION_PAGE as u64 + 1);
    let resolved = Kind::Dispatch.evaluate(s, false, T + 1).await.unwrap();
    assert_eq!(resolved.map(|r| r.id), Some(opened.id));
    // The write looks past the first page too.
    refused_out_of_date(&held.apply(s, true, T + 2).await);
    let again = Kind::Dispatch.evaluate(s, true, T + 3).await.unwrap();
    assert_eq!(again.map(|r| r.id), Some(opened.id + 1));
}
