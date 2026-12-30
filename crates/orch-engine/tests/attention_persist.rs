//! The attention decisions applied to the stored queue (R82, R83, #206), over
//! the file reference and SQLite. Rows are read back through the storage port.

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE, Resolution,
    ResolutionReason, Severity, check_id,
};
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Lane, Principal, ReadSnapshot, Result, Revision,
    Storage, StorageExt, StoreError, WriteWork,
};
use orch_core::test_support::{FixedClock, assert_hermetic, make_agent, make_run, make_task};
use orch_domain::{RunEvent, RunEventType, RunStatus};
use orch_engine::attention::waiting::WaitingInput;
use orch_engine::attention::{WaitingWork, persist};
use orch_engine::attention_page;
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::maintenance::dispatch::SavedDispatch;
use orch_engine::scheduler::metrics::MonotonicClock;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use tempfile::TempDir;
use tokio::sync::{Semaphore, oneshot};

/// Late enough that dispatch work waiting since zero is past its ten minutes.
const T: i64 = 1_000_000;
const GIB: u64 = 1 << 30;
const PROJECT: &str = "p1";
/// Bounds a wait on the test's own signals, never a delay it relies on.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

enum Backend {
    File(Arc<FileStorage>),
    Sqlite(Arc<SqliteStorage>),
}

struct Store {
    root: TempDir,
    backend: Backend,
}

fn data_dir(root: &std::path::Path) -> Arc<DataDir> {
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
    Arc::new(data)
}

fn open_sqlite(root: &std::path::Path) -> SqliteStorage {
    SqliteStorage::open(data_dir(root), StorageOptions::default()).unwrap()
}

impl Store {
    fn new(sqlite: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let backend = match sqlite {
            true => Backend::Sqlite(Arc::new(open_sqlite(root.path()))),
            false => Backend::File(Arc::new(FileStorage::new(root.path()))),
        };
        Self { root, backend }
    }

    /// SQLite that can hide the receipt of its next COMMIT.
    fn with_commit_faults() -> (Self, CommitControl) {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let (storage, control) =
            test_support::open(data_dir(root.path()), StorageOptions::default()).unwrap();
        let backend = Backend::Sqlite(Arc::new(storage));
        (Self { root, backend }, control)
    }

    fn port(&self) -> &dyn Storage {
        match &self.backend {
            Backend::File(s) => s.as_ref(),
            Backend::Sqlite(s) => s.as_ref(),
        }
    }

    fn shared(&self) -> Arc<dyn Storage> {
        match &self.backend {
            Backend::File(s) => s.clone(),
            Backend::Sqlite(s) => s.clone(),
        }
    }

    fn evaluator(&self) -> persist::Evaluator {
        persist::Evaluator::new(self.shared(), principal())
    }

    /// Drop every handle, then open the same directory again.
    async fn reopen(self) -> Self {
        let Self { root, backend } = self;
        let backend = match backend {
            Backend::File(old) => {
                drop(old);
                Backend::File(Arc::new(FileStorage::new(root.path())))
            }
            Backend::Sqlite(old) => {
                old.close().await.unwrap();
                drop(old);
                Backend::Sqlite(Arc::new(open_sqlite(root.path())))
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
    evaluator_readback_with_outside_text,
    evaluator_readback_with_clean_text,
    an_acknowledgement_survives_later_evaluations,
    a_time_before_the_last_transition_is_refused_and_recovers_later,
    a_clock_step_back_does_not_block_a_recurrence,
    an_acknowledgement_that_wins_the_race_is_kept,
    a_resolution_that_wins_the_race_refuses_the_stale_acknowledgement,
    an_acknowledgement_timed_before_a_committed_resolution_is_refused,
    a_stale_observation_cannot_resolve_a_replacement,
    earlier_observation_cannot_resolve_a_replacement_with_equal_time,
    earlier_observation_cannot_resolve_a_replacement_after_clock_rollback,
    abandoned_waiter_keeps_subject_through_retry_and_settlement,
    healthy_observation_cannot_pass_a_delayed_first_open,
    expiry_refusal_resights_and_samples_again,
    expiry_of_a_resolved_row_refuses_its_old_recovery,
    expiry_waits_through_evaluation_retry_and_receipt,
    abandoned_expiry_holds_sighting_until_rollback,
    retirement_discards_pending_work_and_fences_a_replacement,
    retirement_cancels_sampling_and_queued_work,
    sampler_deadline_releases_queued_expiry_without_applying_the_sample,
    retirement_drains_expiry_receipt_before_replacement,
    same_subject_waits_before_sighting_while_other_subjects_progress,
    refused_write_rolls_back_before_next_observation,
    acknowledging_a_resolved_item_does_not_block_a_recurrence,
    two_evaluations_of_one_condition_open_one_item,
    the_dispatch_item_is_found_past_the_first_page,
    a_page_cursor_promises_an_open_item_in_the_same_snapshot,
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

fn hysteresis_band() -> FilesystemSpace {
    FilesystemSpace {
        available_bytes: 5 * GIB + GIB / 2,
        ..space(5)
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

    async fn evaluate(
        self,
        evaluator: &persist::Evaluator,
        present: bool,
        at: i64,
    ) -> Result<Option<Attention>> {
        match self {
            Self::Disk => {
                disk(
                    evaluator,
                    DiskSubject::DataDirectory,
                    space(if present { 1 } else { 50 }),
                    at,
                )
                .await
            }
            Self::Dispatch => dispatch(evaluator, PROJECT, !present, waiting(2), at).await,
        }
    }

    fn recovery(self) -> ResolutionReason {
        match self {
            Self::Disk => ResolutionReason::DiskSpaceRecovered,
            Self::Dispatch => ResolutionReason::DispatchEnabled,
        }
    }
}

async fn disk(
    evaluator: &persist::Evaluator,
    subject: DiskSubject,
    space: FilesystemSpace,
    at: i64,
) -> Result<Option<Attention>> {
    evaluator
        .disk_floor(subject, async || Ok((space, at)))
        .await
}

async fn dispatch(
    evaluator: &persist::Evaluator,
    project: &str,
    enabled: bool,
    work: Option<WaitingWork>,
    at: i64,
) -> Result<Option<Attention>> {
    evaluator
        .dispatch_off(project, async || Ok((enabled, work, at)))
        .await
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
    let evaluator = store.evaluator();
    for kind in KINDS {
        assert_eq!(kind.evaluate(&evaluator, false, T).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![]);

        let opened = kind
            .evaluate(&evaluator, true, T + 100)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (opened.id, opened.revision.get(), opened.opened_at),
            (1, 1, T + 100)
        );
        assert_eq!(
            kind.evaluate(&evaluator, true, T + 200).await.unwrap(),
            None
        );
        assert_eq!(rows(s, kind.scope()).await, vec![opened.clone()]);

        let resolved = kind
            .evaluate(&evaluator, false, T + 300)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((resolved.id, resolved.revision.get()), (1, 2));
        let resolution = resolved.resolution.clone().unwrap();
        assert_eq!(
            (resolution.reason, resolution.at),
            (kind.recovery(), T + 300)
        );
        assert_eq!(
            kind.evaluate(&evaluator, false, T + 400).await.unwrap(),
            None
        );

        let again = kind
            .evaluate(&evaluator, true, T + 500)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (again.id, again.revision.get(), again.resolution.clone()),
            (2, 1, None)
        );
        assert_eq!(rows(s, kind.scope()).await, vec![resolved, again]);
    }
    // Only the decisions' own thresholds move a row: inside the disk band the
    // open item stays, and losing the waiting work resolves the dispatch one.
    let inside = disk(&evaluator, DiskSubject::DataDirectory, space(6), T + 600);
    assert_eq!(inside.await.unwrap(), None);
    let gone = dispatch(&evaluator, PROJECT, false, None, T + 600)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        gone.resolution.map(|r| r.reason),
        Some(ResolutionReason::NoDispatchableWork)
    );
    let before = (rows(s, "").await, rows(s, PROJECT).await);
    drop(evaluator);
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
    let evaluator = store.evaluator();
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
        let row = disk(&evaluator, subject.clone(), space(1), T).await;
        opened.push(row.unwrap().unwrap());
    }
    assert_eq!(rows(s, "").await, opened);

    let resolved = disk(&evaluator, subjects[1].clone(), space(50), T + 1)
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
    let evaluator = store.evaluator();
    let on_disk = Kind::Disk
        .evaluate(&evaluator, true, T)
        .await
        .unwrap()
        .unwrap();
    let mut opened = Vec::new();
    for project in ["p1", "p2"] {
        let row = dispatch(&evaluator, project, false, waiting(3), T).await;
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
    dispatch(&evaluator, "p1", true, waiting(3), T + 1)
        .await
        .unwrap()
        .unwrap();
    drop(evaluator);
    let store = store.reopen().await;
    let s = store.port();
    assert_eq!(rows(s, "").await, vec![on_disk]);
    assert!(rows(s, "p1").await[0].resolution.is_some());
    assert_eq!(rows(s, "p2").await, vec![opened[1].clone()]);
}

const OUTSIDE_TEXT: [&str; 3] = [
    "task-marker \u{1b} sample punctuation ; --yes",
    "agent-marker \u{07} sample punctuation [name]",
    "run-marker \n sample quoted instruction",
];
const MARKERS: [&str; 3] = ["task-marker", "agent-marker", "run-marker"];

struct DispatchOff;

#[async_trait]
impl SavedDispatch for DispatchOff {
    async fn load(&self) -> Result<Option<bool>> {
        Ok(Some(false))
    }

    async fn save(&self, _enabled: bool) -> Result<()> {
        panic!("sampling must only read the dispatch setting");
    }
}

#[derive(Default)]
struct SampleTime(AtomicU64);

impl MonotonicClock for SampleTime {
    fn now(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

async fn evaluator_readback_with_outside_text(store: Store) {
    evaluator_readback(store, OUTSIDE_TEXT).await;

    let invalid = AttentionFacts::DiskFloor {
        subject: DiskSubject::ProjectWorkspaces {
            project: "invalid project id".into(),
        },
        free_bytes: 1,
        floor_bytes: 2,
    };
    assert!(matches!(
        invalid.detail(),
        Err(StoreError::InvalidAttention(_))
    ));
    assert!(matches!(
        invalid.remedy(),
        Err(StoreError::InvalidAttention(_))
    ));
}

async fn evaluator_readback_with_clean_text(store: Store) {
    evaluator_readback(store, ["Check inventory", "reader", "inventory checked"]).await;
}

async fn seed_evaluator_inputs(storage: &dyn Storage, [title, name, output]: [&'static str; 3]) {
    const TASK: &str = "tsk_waiting";
    const AGENT: &str = "agt_reader";
    const RUN: &str = "run_prior";
    for id in [PROJECT, TASK, AGENT, RUN] {
        check_id(id).expect("the fixture uses checked identifiers");
    }
    let task = orch_domain::Task {
        id: TASK.into(),
        title: title.into(),
        assignee: Some(AGENT.into()),
        ..make_task()
    };
    let agent = orch_domain::Agent {
        id: AGENT.into(),
        name: name.into(),
        ..make_agent()
    };
    let run = orch_domain::Run {
        id: RUN.into(),
        task_id: TASK.into(),
        agent_id: AGENT.into(),
        status: RunStatus::Succeeded,
        ..make_run()
    };
    storage
        .transaction(caller(PROJECT), Lane::Claims, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Agent(Box::new(agent)))?;
            unit.create(Entity::Run(Box::new(run)))?;
            // Seed fenced event history and release the synthetic lease in
            // this transaction, leaving the task available to the sampler.
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: RUN.into(),
                },
                T,
            )?
            else {
                panic!("the invented event lease should be granted");
            };
            unit.append_events(
                RUN,
                &lease.lineage,
                lease.epoch,
                &[SequencedEvent {
                    seq: 1,
                    event: RunEvent {
                        timestamp: "2025-01-01T00:00:00.000Z".into(),
                        event_type: RunEventType::AgentOutput,
                        data: serde_json::json!({"text": output}),
                    },
                }],
            )?;
            unit.release_lease(TASK, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .expect("seed the three sources of text");

    let snapshot = storage
        .read(caller(PROJECT))
        .await
        .expect("read fixture sources");
    let task = snapshot
        .get(EntityKind::Task, TASK)
        .await
        .expect("read task")
        .expect("the fixture task exists");
    let agent = snapshot
        .get(EntityKind::Agent, AGENT)
        .await
        .expect("read agent")
        .expect("the fixture agent exists");
    let Entity::Task(task) = task.entity else {
        panic!("expected a task")
    };
    let Entity::Agent(agent) = agent.entity else {
        panic!("expected an agent")
    };
    assert_eq!(task.title, title);
    assert_eq!(agent.name, name);
    let events = snapshot
        .read_events(RUN, 0, 10)
        .await
        .expect("read stored output");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.event_type, RunEventType::AgentOutput);
    assert_eq!(events[0].event.data, serde_json::json!({"text": output}));
    assert!(
        snapshot
            .read_lease(&task.id)
            .await
            .expect("read lease")
            .is_none()
    );
}

async fn evaluator_readback(store: Store, text: [&'static str; 3]) {
    seed_evaluator_inputs(store.port(), text).await;

    let evaluator = store.evaluator();
    let wall = Arc::new(FixedClock::at(T));
    let monotonic = Arc::new(SampleTime::default());
    let mut waiting = WaitingInput::new(
        store.shared(),
        Arc::new(DispatchOff),
        caller(PROJECT),
        None,
        wall.clone(),
        monotonic.clone(),
    );
    assert_eq!(
        evaluator
            .dispatch_off(PROJECT, async || waiting.sample().await)
            .await
            .expect("sample the first sighting"),
        None
    );
    monotonic.0.store(600_000, Ordering::SeqCst);
    wall.set_ms(1_600_000);
    evaluator
        .dispatch_off(PROJECT, async || waiting.sample().await)
        .await
        .expect("evaluate ten minutes of waiting")
        .expect("warning opened");
    disk(&evaluator, DiskSubject::DataDirectory, space(1), T)
        .await
        .expect("evaluate the data directory")
        .expect("data directory finding opened");
    disk(
        &evaluator,
        DiskSubject::ProjectWorkspaces {
            project: PROJECT.into(),
        },
        space(2),
        T + 1,
    )
    .await
    .expect("evaluate workspaces")
    .expect("workspaces finding opened");

    drop((waiting, evaluator));
    let store = store.reopen().await;
    let data = Attention {
        id: 1,
        facts: AttentionFacts::DiskFloor {
            subject: DiskSubject::DataDirectory,
            free_bytes: 1_073_741_824,
            floor_bytes: 5_368_709_120,
        },
        opened_at: 1_000_000,
        revision: Revision::ONE,
        acknowledgement: None,
        resolution: None,
    };
    let workspaces = Attention {
        id: 2,
        facts: AttentionFacts::DiskFloor {
            subject: DiskSubject::ProjectWorkspaces {
                project: "p1".into(),
            },
            free_bytes: 2_147_483_648,
            floor_bytes: 5_368_709_120,
        },
        opened_at: 1_000_001,
        ..data.clone()
    };
    let dispatch = Attention {
        id: 1,
        facts: AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 1,
            oldest_waiting_at: 1_000_000,
        },
        opened_at: 1_600_000,
        ..data.clone()
    };

    for (scope, expected) in [
        ("", vec![data, workspaces]),
        (PROJECT, vec![dispatch]),
        ("p2", vec![]),
    ] {
        let snapshot = store
            .port()
            .read(caller(scope))
            .await
            .expect("fresh point snapshot");
        for row in &expected {
            assert_eq!(
                snapshot.read_attention(row.id).await.expect("scoped get"),
                Some(row.clone())
            );
        }
        if !scope.is_empty() {
            assert_eq!(
                snapshot
                    .read_attention(2)
                    .await
                    .expect("foreign ID is absent"),
                None
            );
        }
        if scope == "p2" {
            assert_eq!(
                snapshot
                    .read_attention(1)
                    .await
                    .expect("foreign ID is absent"),
                None
            );
        }
        drop(snapshot);

        let actual = rows(store.port(), scope).await;
        assert_eq!(actual, expected, "fresh scoped page for {scope:?}");
        for row in actual {
            let facts = &row.facts;
            let (title, detail, remedy, severity) = match (scope, row.id) {
                ("", 1) => (
                    "Free disk space is below the floor",
                    "The filesystem for data directory has 1073741824 free bytes; the floor is 5368709120 bytes.",
                    "Free disk space on the affected filesystem.",
                    Severity::Blocking,
                ),
                ("", 2) => (
                    "Free disk space is below the floor",
                    "The filesystem for workspaces of project p1 has 2147483648 free bytes; the floor is 5368709120 bytes.",
                    "Free disk space on the affected filesystem.",
                    Severity::Blocking,
                ),
                (PROJECT, 1) => (
                    "Dispatch is off with work waiting",
                    "Dispatch is off with 1 tasks waiting; the oldest has waited since UTC millisecond 1000000.",
                    "Enable dispatch or remove the waiting work.",
                    Severity::Warning,
                ),
                _ => panic!("unexpected row in scope {scope:?}: {row:?}"),
            };
            let shown_detail = facts.detail().expect("render checked detail");
            let shown_remedy = facts.remedy().expect("render checked remedy");
            assert_eq!(
                (
                    facts.title(),
                    shown_detail.as_str(),
                    shown_remedy,
                    facts.severity()
                ),
                (title, detail, remedy, severity)
            );
            let json = serde_json::to_string(facts).expect("serialize reopened facts");
            for rendered in [json.as_str(), facts.title(), &shown_detail, shown_remedy] {
                for marker in MARKERS {
                    assert!(!rendered.contains(marker), "outside text in {rendered:?}");
                }
            }
        }
    }
}

async fn an_acknowledgement_survives_later_evaluations(mut store: Store) {
    for kind in KINDS {
        let s = store.port();
        let evaluator = store.evaluator();
        let opened = kind.evaluate(&evaluator, true, T).await.unwrap().unwrap();
        let acked = acknowledge(s, &opened, kind.scope(), T + 1).await.unwrap();
        drop(evaluator);
        store = store.reopen().await;
        let s = store.port();
        let evaluator = store.evaluator();
        assert_eq!(kind.evaluate(&evaluator, true, T + 2).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![acked.clone()]);

        let resolved = kind
            .evaluate(&evaluator, false, T + 3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resolved.acknowledgement, acked.acknowledgement);
        assert_eq!(resolved.revision.get(), 3);
        // The recurrence is a new finding; nobody has seen it.
        let again = kind
            .evaluate(&evaluator, true, T + 4)
            .await
            .unwrap()
            .unwrap();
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
            let evaluator = store.evaluator();
            let mut row = kind.evaluate(&evaluator, true, T).await.unwrap().unwrap();
            if let Some(at) = acked_at {
                row = acknowledge(s, &row, kind.scope(), at).await.unwrap();
            }
            let before = rows(s, kind.scope()).await;
            for at in &refused {
                refused_backwards(kind.evaluate(&evaluator, false, *at).await);
                assert_eq!(rows(s, kind.scope()).await, before, "{kind:?} at={at}");
            }
            drop(evaluator);
            store = store.reopen().await;
            let s = store.port();
            let evaluator = store.evaluator();
            assert_eq!(rows(s, kind.scope()).await, before);

            let resolved = kind
                .evaluate(&evaluator, false, accepted)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(resolved.id, row.id);
            assert_eq!(resolved.acknowledgement, row.acknowledgement);
            assert_eq!(resolved.resolution.map(|r| r.at), Some(accepted));
        }
    }
}

async fn a_clock_step_back_does_not_block_a_recurrence(store: Store) {
    let s = store.port();
    let evaluator = store.evaluator();
    for kind in KINDS {
        kind.evaluate(&evaluator, true, T + 100)
            .await
            .unwrap()
            .unwrap();
        let first = kind
            .evaluate(&evaluator, false, T + 200)
            .await
            .unwrap()
            .unwrap();
        let again = kind
            .evaluate(&evaluator, true, T + 50)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((again.id, again.opened_at), (2, T + 50));
        refused_backwards(kind.evaluate(&evaluator, false, T + 49).await);
        let second = kind
            .evaluate(&evaluator, false, T + 50)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows(s, kind.scope()).await, vec![first, second]);
    }
}

/// Gates writer submission and the receipt separately, around real stores.
struct Held {
    inner: Arc<dyn Storage>,
    reads: AtomicUsize,
    arrived: Semaphore,
    release: Semaphore,
    committed: Semaphore,
    receipt: Semaphore,
    overload_once: AtomicBool,
    refuse_after_work: AtomicBool,
    answers: Arc<Mutex<Vec<bool>>>,
}

/// Records what the evaluator's own evidence answered. The SQLite writer asks
/// only when it cannot tell whether its COMMIT took effect.
struct Witness {
    inner: Arc<dyn CommitEvidence>,
    answers: Arc<Mutex<Vec<bool>>>,
}

#[async_trait]
impl CommitEvidence for Witness {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> Result<bool> {
        let answer = self.inner.committed(snapshot).await;
        if let Ok(committed) = answer {
            self.answers.lock().unwrap().push(committed);
        }
        answer
    }
}

impl Held {
    fn new(inner: Arc<dyn Storage>) -> Self {
        Self {
            inner,
            reads: AtomicUsize::new(0),
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
            committed: Semaphore::new(0),
            receipt: Semaphore::new(0),
            overload_once: AtomicBool::new(false),
            refuse_after_work: AtomicBool::new(false),
            answers: Arc::default(),
        }
    }

    fn with_rollback(&self, work: WriteWork) -> WriteWork {
        let refuse = self.refuse_after_work.swap(false, Ordering::SeqCst);
        Box::new(move |unit| {
            work(unit)?;
            if refuse {
                return Err(orch_core::Error::other("test rollback").into());
            }
            Ok(())
        })
    }
}

async fn signal(semaphore: &Semaphore) {
    tokio::time::timeout(PATIENCE, semaphore.acquire())
        .await
        .expect("missing test signal")
        .unwrap()
        .forget();
}

#[async_trait]
impl Storage for Held {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        self.arrived.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        let result = self
            .inner
            .write(caller, lane, self.with_rollback(work))
            .await;
        self.committed.add_permits(1);
        self.receipt.acquire().await.unwrap().forget();
        result
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.arrived.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if self.overload_once.swap(false, Ordering::SeqCst) {
            return Err(orch_core::Error::other("overloaded").into());
        }
        let evidence = Arc::new(Witness {
            inner: evidence,
            answers: self.answers.clone(),
        });
        let result = self
            .inner
            .write_daemon_owned(caller, lane, self.with_rollback(work), evidence)
            .await;
        self.committed.add_permits(1);
        self.receipt.acquire().await.unwrap().forget();
        result
    }
}

/// Let the test act after sighting and before the backend sees the write.
async fn interleaved<F: Future>(
    store: &Store,
    kind: Kind,
    present: bool,
    at: i64,
    meanwhile: F,
) -> (Result<Option<Attention>>, F::Output) {
    let held = Arc::new(Held::new(store.shared()));
    let evaluator = persist::Evaluator::new(held.clone(), principal());
    tokio::join!(kind.evaluate(&evaluator, present, at), async {
        signal(&held.arrived).await;
        let output = meanwhile.await;
        held.release.add_permits(1);
        held.receipt.add_permits(1);
        output
    })
}

async fn an_acknowledgement_that_wins_the_race_is_kept(store: Store) {
    let s = store.port();
    for kind in KINDS {
        // In the millisecond of the observation, and after it.
        for (opened_at, acked_at) in [(T, T + 10), (T + 100, T + 111)] {
            let opened = kind
                .evaluate(&store.evaluator(), true, opened_at)
                .await
                .unwrap()
                .unwrap();
            let ack = acknowledge(s, &opened, kind.scope(), acked_at);
            let (stale, acked) = interleaved(&store, kind, false, opened_at + 10, ack).await;
            let acked = acked.unwrap();
            refused_replaced(&stale, &opened);
            assert_eq!(rows(s, kind.scope()).await.last(), Some(&acked));

            // The next evaluation sees the acknowledgement and resolves.
            let evaluator = store.evaluator();
            let next = kind
                .evaluate(&evaluator, false, opened_at + 60)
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
    let evaluator = store.evaluator();
    for kind in KINDS {
        let seen = kind.evaluate(&evaluator, true, T).await.unwrap().unwrap();
        let resolved = kind
            .evaluate(&evaluator, false, T + 1)
            .await
            .unwrap()
            .unwrap();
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
        assert_eq!(kind.evaluate(&evaluator, false, T + 4).await.unwrap(), None);
        assert_eq!(rows(s, kind.scope()).await, vec![acked]);
    }
}

async fn an_acknowledgement_timed_before_a_committed_resolution_is_refused(mut store: Store) {
    // Every reason a decision resolves with, and the kind it resolves.
    for (kind, reason) in [
        (Kind::Disk, ResolutionReason::DiskSpaceRecovered),
        (Kind::Dispatch, ResolutionReason::DispatchEnabled),
        (Kind::Dispatch, ResolutionReason::NoDispatchableWork),
    ] {
        let s = store.port();
        let evaluator = store.evaluator();
        let seen = kind.evaluate(&evaluator, true, T).await.unwrap().unwrap();
        let resolved = match reason {
            ResolutionReason::NoDispatchableWork => {
                dispatch(&evaluator, PROJECT, false, None, T + 20).await
            }
            _ => kind.evaluate(&evaluator, false, T + 20).await,
        }
        .unwrap()
        .unwrap();
        assert_eq!(
            resolved.resolution.as_ref().map(|r| (r.reason, r.at)),
            Some((reason, T + 20))
        );
        let before = rows(s, kind.scope()).await;
        assert_eq!(before.last(), Some(&resolved), "{reason:?}");

        // Both the revision and the time are behind: the revision is answered.
        let stale = acknowledge(s, &seen, kind.scope(), T + 10).await;
        assert!(
            matches!(
                stale,
                Err(StoreError::StaleAttentionRevision { id, expected, actual })
                    if id == seen.id && expected == seen.revision && actual == Some(resolved.revision)
            ),
            "{reason:?} {stale:?}"
        );
        assert_eq!(rows(s, kind.scope()).await, before, "{reason:?}");

        let early = acknowledge(s, &resolved, kind.scope(), T + 19).await;
        refused_backwards(early.map(Some));
        assert_eq!(rows(s, kind.scope()).await, before, "{reason:?}");

        drop(evaluator);
        store = store.reopen().await;
        let s = store.port();
        assert_eq!(rows(s, kind.scope()).await, before, "{reason:?}");

        // The millisecond of the resolution is not before it.
        let acked = acknowledge(s, &resolved, kind.scope(), T + 20)
            .await
            .unwrap();
        assert_eq!(
            (&acked.resolution, acked.revision.get()),
            (&resolved.resolution, 3),
            "{reason:?}"
        );
        assert_eq!(acked.acknowledgement.as_ref().map(|a| a.at), Some(T + 20));
        let mut after = before;
        *after.last_mut().unwrap() = acked;
        assert_eq!(rows(s, kind.scope()).await, after, "{reason:?}");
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
        let original = kind
            .evaluate(&store.evaluator(), true, T)
            .await
            .unwrap()
            .unwrap();
        let (stale, replacement) = interleaved(&store, kind, false, T + 10, async {
            let prior = original.clone();
            s.transaction(caller(kind.scope()), Lane::Maintenance, move |unit| {
                unit.resolve_attention(prior.id, prior.revision, kind.recovery(), T + 10)?;
                unit.open_attention(&prior.facts, replaced_at)
            })
            .await
            .unwrap()
        })
        .await;
        refused_replaced(&stale, &original);
        let rows = rows(s, kind.scope()).await;
        assert_eq!(rows.len(), 2, "{kind:?}");
        assert_eq!(rows[1], replacement, "{kind:?}");
    }
}

async fn healthy_observation_cannot_pass_a_delayed_first_open(store: Store) {
    for kind in KINDS {
        let held = Arc::new(Held::new(store.shared()));
        let evaluator = persist::Evaluator::new(held.clone(), principal());
        let mut low = Box::pin(kind.evaluate(&evaluator, true, T));
        let mut recovery = Box::pin(kind.evaluate(&evaluator, false, T + 1));
        tokio::select! {
            () = signal(&held.arrived) => {},
            result = &mut low => panic!("first open did not wait: {result:?}"),
        }
        assert!(futures::poll!(&mut recovery).is_pending());
        assert_eq!(held.reads.load(Ordering::SeqCst), 1);
        assert!(rows(store.port(), kind.scope()).await.is_empty());

        held.release.add_permits(2);
        held.receipt.add_permits(2);
        let (opened, resolved) =
            tokio::time::timeout(PATIENCE, async { tokio::join!(low, recovery) })
                .await
                .unwrap();
        let opened = opened.unwrap().unwrap();
        let resolved = resolved.unwrap().expect("recovery must see the first open");
        assert_eq!(resolved.id, opened.id);
        assert_eq!(
            resolved.resolution.as_ref().unwrap().reason,
            kind.recovery()
        );

        // The disk band would retain a false block if the healthy observation
        // had passed the delayed open while the queue was still empty.
        if matches!(kind, Kind::Disk) {
            assert_eq!(
                disk(
                    &evaluator,
                    DiskSubject::DataDirectory,
                    hysteresis_band(),
                    T + 2
                )
                .await
                .unwrap(),
                None
            );
        }
        assert_eq!(rows(store.port(), kind.scope()).await, vec![resolved]);
    }
}

async fn expiry_refusal_resights_and_samples_again(store: Store) {
    let s = store.port();
    for kind in KINDS {
        for still_present in [false, true] {
            let evaluator = store.evaluator();
            kind.evaluate(&evaluator, true, T).await.unwrap().unwrap();
            let resolved = kind
                .evaluate(&evaluator, false, T + 1)
                .await
                .unwrap()
                .unwrap();
            drop(evaluator);

            let held = Arc::new(Held::new(store.shared()));
            let evaluator = persist::Evaluator::new(held.clone(), principal());
            let probes = AtomicUsize::new(0);
            let observe = async {
                match kind {
                    Kind::Disk => {
                        evaluator
                            .disk_floor(DiskSubject::DataDirectory, async || {
                                let n = probes.fetch_add(1, Ordering::SeqCst);
                                let space = if n == 0 || still_present {
                                    space(1)
                                } else {
                                    hysteresis_band()
                                };
                                Ok((space, T + 3 + n as i64))
                            })
                            .await
                    }
                    Kind::Dispatch => {
                        evaluator
                            .dispatch_off(PROJECT, async || {
                                let n = probes.fetch_add(1, Ordering::SeqCst);
                                Ok((n != 0 && !still_present, waiting(2), T + 3 + n as i64))
                            })
                            .await
                    }
                }
            };
            let mut pending = Box::pin(observe);
            tokio::select! {
                () = signal(&held.arrived) => {},
                result = &mut pending => panic!("open did not wait: {result:?}"),
            }
            // Force a refusal by exercising the storage port directly. A
            // production expiry producer has to use the shared evaluator.
            let expired = s
                .transaction(caller(kind.scope()), Lane::Maintenance, |unit| {
                    unit.expire_attention(T + 2, 1)
                })
                .await
                .unwrap();
            assert_eq!(expired, 1);
            held.release.add_permits(2);
            held.receipt.add_permits(2);
            let observed = tokio::time::timeout(PATIENCE, pending)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(held.reads.load(Ordering::SeqCst), 2);
            assert_eq!(probes.load(Ordering::SeqCst), 2);
            if still_present {
                let fresh = observed.unwrap();
                assert_eq!(fresh.id, resolved.id + 1);
                assert_eq!(fresh.opened_at, T + 4);
                assert_eq!(rows(s, kind.scope()).await, vec![fresh]);
            } else {
                assert!(observed.is_none());
                assert!(rows(s, kind.scope()).await.is_empty());
            }
        }
    }
}

async fn expiry_of_a_resolved_row_refuses_its_old_recovery(store: Store) {
    let s = store.port();
    for kind in KINDS {
        let opened = kind
            .evaluate(&store.evaluator(), true, T)
            .await
            .unwrap()
            .unwrap();
        let held = Arc::new(Held::new(store.shared()));
        let evaluator = persist::Evaluator::new(held.clone(), principal());
        let probes = AtomicUsize::new(0);
        let mut pending = Box::pin(async {
            match kind {
                Kind::Disk => {
                    evaluator
                        .disk_floor(DiskSubject::DataDirectory, async || {
                            let n = probes.fetch_add(1, Ordering::SeqCst);
                            Ok((space(if n == 0 { 50 } else { 1 }), T + 1 + n as i64))
                        })
                        .await
                }
                Kind::Dispatch => {
                    evaluator
                        .dispatch_off(PROJECT, async || {
                            let n = probes.fetch_add(1, Ordering::SeqCst);
                            Ok((n == 0, waiting(2), T + 1 + n as i64))
                        })
                        .await
                }
            }
        });
        tokio::select! {
            () = signal(&held.arrived) => {},
            result = &mut pending => panic!("resolution did not wait: {result:?}"),
        }
        let (id, revision) = (opened.id, opened.revision);
        assert_eq!(
            s.transaction(caller(kind.scope()), Lane::Maintenance, move |unit| {
                unit.resolve_attention(id, revision, kind.recovery(), T + 1)?;
                unit.expire_attention(T + 2, 1)
            })
            .await
            .unwrap(),
            1
        );
        held.release.add_permits(2);
        held.receipt.add_permits(2);
        let fresh = tokio::time::timeout(PATIENCE, pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(held.reads.load(Ordering::SeqCst), 2);
        assert_eq!(probes.load(Ordering::SeqCst), 2);
        assert_eq!(fresh.id, opened.id + 1);
        assert_eq!(fresh.opened_at, T + 2);
        assert_eq!(rows(s, kind.scope()).await, vec![fresh]);
    }
}

async fn expiry_waits_through_evaluation_retry_and_receipt(store: Store) {
    for kind in KINDS {
        let initial = store.evaluator();
        kind.evaluate(&initial, true, T).await.unwrap().unwrap();
        let resolved = kind
            .evaluate(&initial, false, T + 1)
            .await
            .unwrap()
            .unwrap();
        drop(initial);

        let held = Arc::new(Held::new(store.shared()));
        held.overload_once.store(true, Ordering::SeqCst);
        let evaluator = persist::Evaluator::new(held.clone(), principal());
        let mut pending = Box::pin(kind.evaluate(&evaluator, true, T + 2));
        tokio::select! {
            () = signal(&held.arrived) => {},
            result = &mut pending => panic!("open did not wait: {result:?}"),
        }
        let mut expiry = Box::pin(evaluator.expire(kind.scope(), T + 5, 1));
        assert!(futures::poll!(&mut expiry).is_pending());
        assert_eq!(held.arrived.available_permits(), 0);

        held.release.add_permits(1);
        signal(&held.arrived).await; // Retry after the admission refusal.
        assert!(futures::poll!(&mut expiry).is_pending());
        assert_eq!(held.arrived.available_permits(), 0);
        held.release.add_permits(1);
        signal(&held.committed).await;
        assert!(futures::poll!(&mut expiry).is_pending());
        assert_eq!(held.arrived.available_permits(), 0);
        assert_eq!(rows(store.port(), kind.scope()).await[0], resolved);

        held.receipt.add_permits(1);
        let opened = tokio::time::timeout(PATIENCE, pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        held.release.add_permits(1);
        held.receipt.add_permits(1);
        assert_eq!(
            tokio::time::timeout(PATIENCE, expiry)
                .await
                .unwrap()
                .unwrap(),
            1
        );
        assert_eq!(rows(store.port(), kind.scope()).await, vec![opened.clone()]);

        held.release.add_permits(2);
        held.receipt.add_permits(2);
        let recovery = kind
            .evaluate(&evaluator, false, T + 3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovery.id, opened.id);
        assert_eq!(evaluator.expire(kind.scope(), T + 5, 1).await.unwrap(), 1);
        if matches!(kind, Kind::Disk) {
            assert_eq!(
                disk(
                    &evaluator,
                    DiskSubject::DataDirectory,
                    hysteresis_band(),
                    T + 6
                )
                .await
                .unwrap(),
                None
            );
        }
        assert!(rows(store.port(), kind.scope()).await.is_empty());
    }
}

async fn abandoned_expiry_holds_sighting_until_rollback(store: Store) {
    for kind in KINDS {
        let initial = store.evaluator();
        kind.evaluate(&initial, true, T).await.unwrap().unwrap();
        let resolved = kind
            .evaluate(&initial, false, T + 1)
            .await
            .unwrap()
            .unwrap();
        drop(initial);

        let held = Arc::new(Held::new(store.shared()));
        held.refuse_after_work.store(true, Ordering::SeqCst);
        let evaluator = persist::Evaluator::new(held.clone(), principal());
        let mut expiry = Box::pin(evaluator.expire(kind.scope(), T + 2, 1));
        tokio::select! {
            () = signal(&held.arrived) => {},
            result = &mut expiry => panic!("expiry did not wait: {result:?}"),
        }
        drop(expiry);
        let mut fresh = Box::pin(kind.evaluate(&evaluator, true, T + 3));
        assert!(futures::poll!(&mut fresh).is_pending());
        assert_eq!(held.reads.load(Ordering::SeqCst), 0);
        held.release.add_permits(1);
        signal(&held.committed).await;
        assert_eq!(
            rows(store.port(), kind.scope()).await,
            vec![resolved.clone()]
        );
        assert!(futures::poll!(&mut fresh).is_pending());
        assert_eq!(held.reads.load(Ordering::SeqCst), 0);
        held.receipt.add_permits(1);

        held.release.add_permits(1);
        held.receipt.add_permits(1);
        let fresh = tokio::time::timeout(PATIENCE, fresh)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(fresh.id, resolved.id + 1);
        assert_eq!(
            rows(store.port(), kind.scope()).await,
            vec![resolved.clone(), fresh.clone()]
        );
        held.release.add_permits(1);
        held.receipt.add_permits(1);
        assert_eq!(evaluator.expire(kind.scope(), T + 2, 1).await.unwrap(), 1);
        assert_eq!(rows(store.port(), kind.scope()).await, vec![fresh]);
    }
}

async fn acknowledging_a_resolved_item_does_not_block_a_recurrence(store: Store) {
    let s = store.port();
    for kind in KINDS {
        let evaluator = store.evaluator();
        kind.evaluate(&evaluator, true, T).await.unwrap().unwrap();
        let resolved = kind
            .evaluate(&evaluator, false, T + 1)
            .await
            .unwrap()
            .unwrap();
        drop(evaluator);
        let (again, acked) = interleaved(
            &store,
            kind,
            true,
            T + 3,
            acknowledge(s, &resolved, kind.scope(), T + 2),
        )
        .await;
        assert_eq!(again.unwrap().unwrap().id, 2, "{kind:?}");
        assert_eq!(rows(s, kind.scope()).await[0], acked.unwrap());
    }
}

async fn abandoned_waiter_keeps_subject_through_retry_and_settlement(store: Store) {
    for kind in KINDS {
        let held = Arc::new(Held::new(store.shared()));
        held.overload_once.store(true, Ordering::SeqCst);
        let evaluator = persist::Evaluator::new(held.clone(), principal());
        let mut low = Box::pin(kind.evaluate(&evaluator, true, T));
        tokio::select! {
            () = signal(&held.arrived) => {},
            result = &mut low => panic!("first open did not wait: {result:?}"),
        }
        drop(low);
        let mut healthy = Box::pin(kind.evaluate(&evaluator, false, T + 1));
        assert!(futures::poll!(&mut healthy).is_pending());
        held.release.add_permits(1); // First submission refuses admission.
        signal(&held.arrived).await; // Retry still owns the subject.
        assert_eq!(held.reads.load(Ordering::SeqCst), 1);
        held.release.add_permits(1);
        signal(&held.committed).await;
        assert!(futures::poll!(&mut healthy).is_pending());
        assert_eq!(held.reads.load(Ordering::SeqCst), 1);

        held.release.add_permits(1);
        held.receipt.add_permits(2);
        let resolved = tokio::time::timeout(PATIENCE, healthy)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(rows(store.port(), kind.scope()).await, vec![resolved]);
    }
}

async fn retirement_discards_pending_work_and_fences_a_replacement(store: Store) {
    let held = Arc::new(Held::new(store.shared()));
    let old = persist::Evaluator::new(held.clone(), principal());
    let mut pending = Box::pin(Kind::Disk.evaluate(&old, true, T));
    tokio::select! {
        () = signal(&held.arrived) => {},
        result = &mut pending => panic!("old write did not wait: {result:?}"),
    }
    let mut retire = Box::pin(old.retire());
    assert!(futures::poll!(&mut retire).is_pending());
    held.release.add_permits(1);
    signal(&held.committed).await;
    assert!(rows(store.port(), "").await.is_empty());
    assert!(futures::poll!(&mut retire).is_pending());
    held.receipt.add_permits(1);
    tokio::time::timeout(PATIENCE, retire).await.unwrap();
    assert_eq!(
        pending.await.unwrap_err().to_string(),
        "attention evaluator retired"
    );
    drop(old);

    // Reopen the same location and start a fresh generation.
    drop(held);
    let store = store.reopen().await;
    let current = store.evaluator();
    assert_eq!(
        disk(
            &current,
            DiskSubject::DataDirectory,
            hysteresis_band(),
            T + 1
        )
        .await
        .unwrap(),
        None
    );
    assert!(rows(store.port(), "").await.is_empty());
    assert_eq!(
        Kind::Disk
            .evaluate(&current, true, T + 2)
            .await
            .unwrap()
            .unwrap()
            .id,
        1
    );
}

async fn retirement_cancels_sampling_and_queued_work(store: Store) {
    let evaluator = store.evaluator();
    let sampling = Semaphore::new(0);
    let mut old = Box::pin(evaluator.disk_floor(DiskSubject::DataDirectory, async || {
        sampling.add_permits(1);
        std::future::pending().await
    }));
    tokio::select! {
        () = signal(&sampling) => {},
        result = &mut old => panic!("old sample did not wait: {result:?}"),
    }
    let mut queued = Box::pin(evaluator.disk_floor(DiskSubject::DataDirectory, async || {
        panic!("retired work reached the sampler");
    }));
    assert!(futures::poll!(&mut queued).is_pending());
    tokio::time::timeout(PATIENCE, evaluator.retire())
        .await
        .unwrap();
    for result in [old.await, queued.await] {
        assert_eq!(
            result.unwrap_err().to_string(),
            "attention evaluator retired"
        );
    }
    assert!(rows(store.port(), "").await.is_empty());
}

async fn sampler_deadline_releases_queued_expiry_without_applying_the_sample(store: Store) {
    let held = Arc::new(Held::new(store.shared()));
    // Three setup evaluations, the expiry and the last dispatch evaluation.
    held.release.add_permits(5);
    held.receipt.add_permits(5);
    let evaluator = persist::Evaluator::new(held.clone(), principal());
    Kind::Disk.evaluate(&evaluator, true, T).await.unwrap();
    let resolved = Kind::Disk
        .evaluate(&evaluator, false, T + 1)
        .await
        .unwrap()
        .unwrap();
    let open = Kind::Disk
        .evaluate(&evaluator, true, T + 2)
        .await
        .unwrap()
        .unwrap();

    let sampling = Semaphore::new(0);
    let deadline = Semaphore::new(0);
    let (late_sample, sample) = oneshot::channel();
    let mut sample = Some(sample);
    let mut evaluation = Box::pin(evaluator.disk_floor(DiskSubject::DataDirectory, async || {
        let sample = sample.take().expect("only one sample");
        sampling.add_permits(1);
        // The caller's deadline, advanced by the test independently of the probe.
        tokio::select! {
            biased;
            permit = deadline.acquire() => {
                permit.unwrap().forget();
                Err(orch_core::Error::other("test sampler deadline elapsed").into())
            }
            result = sample => Ok(result.expect("probe result")),
        }
    }));
    tokio::select! {
        () = signal(&sampling) => {},
        result = &mut evaluation => panic!("sample did not wait: {result:?}"),
    }
    let mut expiry = Box::pin(evaluator.expire("", T + 4, 1));
    assert!(futures::poll!(&mut expiry).is_pending());
    let submitted = held.arrived.available_permits();
    assert_eq!(rows(store.port(), "").await, [resolved, open.clone()]);
    // Give a submitted expiry a turn on the current-thread runtime.
    tokio::task::yield_now().await;
    assert_eq!(
        held.arrived.available_permits(),
        submitted,
        "expiry reached the writer before the sampler deadline"
    );

    deadline.add_permits(1);
    assert_eq!(
        tokio::time::timeout(PATIENCE, evaluation.as_mut())
            .await
            .unwrap()
            .unwrap_err()
            .to_string(),
        "test sampler deadline elapsed"
    );
    // The late healthy sample would resolve the open item if it were applied.
    assert!(late_sample.send((space(50), T + 3)).is_err());
    assert_eq!(
        tokio::time::timeout(PATIENCE, expiry)
            .await
            .unwrap()
            .unwrap(),
        1
    );
    assert_eq!(held.arrived.available_permits(), submitted + 1);
    assert_eq!(rows(store.port(), "").await, [open]);

    let unrelated =
        tokio::time::timeout(PATIENCE, Kind::Dispatch.evaluate(&evaluator, true, T + 5))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    assert_eq!(rows(store.port(), PROJECT).await, [unrelated]);
}

async fn retirement_drains_expiry_receipt_before_replacement(store: Store) {
    let initial = store.evaluator();
    Kind::Disk.evaluate(&initial, true, T).await.unwrap();
    Kind::Disk.evaluate(&initial, false, T + 1).await.unwrap();
    drop(initial);

    let held = Arc::new(Held::new(store.shared()));
    let old = persist::Evaluator::new(held.clone(), principal());
    {
        let mut expiry = Box::pin(old.expire("", T + 2, 1));
        tokio::select! {
            () = signal(&held.arrived) => {},
            result = &mut expiry => panic!("expiry did not wait: {result:?}"),
        }
        held.release.add_permits(1);
        signal(&held.committed).await;
        assert!(rows(store.port(), "").await.is_empty());

        let mut queued = Box::pin(old.disk_floor(DiskSubject::DataDirectory, async || {
            panic!("queued evaluation sampled during expiry settlement");
        }));
        assert!(futures::poll!(&mut queued).is_pending());
        let mut shutdown = Box::pin(old.retire());
        assert!(futures::poll!(&mut shutdown).is_pending());
        assert_eq!(
            tokio::time::timeout(PATIENCE, queued)
                .await
                .unwrap()
                .unwrap_err()
                .to_string(),
            "attention evaluator retired"
        );
        // The daemon still owns the write after the expiry waiter is dropped.
        drop(expiry);
        assert!(futures::poll!(&mut shutdown).is_pending());
        held.receipt.add_permits(1);
        tokio::time::timeout(PATIENCE, shutdown).await.unwrap();
    }
    drop(old);
    drop(held);

    let store = store.reopen().await;
    assert!(rows(store.port(), "").await.is_empty());
    let current = store.evaluator();
    let opened = Kind::Disk
        .evaluate(&current, true, T + 3)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows(store.port(), "").await, [opened]);
}

async fn same_subject_waits_before_sighting_while_other_subjects_progress(store: Store) {
    let held = Arc::new(Held::new(store.shared()));
    let evaluator = persist::Evaluator::new(held.clone(), principal());
    let workspace = DiskSubject::ProjectWorkspaces {
        project: PROJECT.into(),
    };
    let sampling = Semaphore::new(0);
    let mut old = Box::pin(evaluator.disk_floor(workspace.clone(), async || {
        sampling.add_permits(1);
        std::future::pending().await
    }));
    tokio::select! {
        () = signal(&sampling) => {},
        result = &mut old => panic!("old sample did not wait: {result:?}"),
    }
    let mut same = Box::pin(disk(&evaluator, workspace, space(50), T));
    assert!(futures::poll!(&mut same).is_pending());
    assert_eq!(held.reads.load(Ordering::SeqCst), 1);

    for subject in [
        DiskSubject::DataDirectory,
        DiskSubject::ProjectWorkspaces {
            project: "p2".into(),
        },
    ] {
        assert_eq!(
            tokio::time::timeout(PATIENCE, disk(&evaluator, subject, space(50), T))
                .await
                .unwrap()
                .unwrap(),
            None
        );
    }
    assert_eq!(
        tokio::time::timeout(PATIENCE, dispatch(&evaluator, PROJECT, true, None, T))
            .await
            .unwrap()
            .unwrap(),
        None
    );
    drop(old);
    assert_eq!(
        tokio::time::timeout(PATIENCE, same).await.unwrap().unwrap(),
        None
    );
    assert_eq!(held.reads.load(Ordering::SeqCst), 5);

    let mut first_project = Box::pin(evaluator.dispatch_off(PROJECT, async || {
        sampling.add_permits(1);
        std::future::pending().await
    }));
    tokio::select! {
        () = signal(&sampling) => {},
        result = &mut first_project => panic!("first project did not wait: {result:?}"),
    }
    assert_eq!(
        tokio::time::timeout(PATIENCE, dispatch(&evaluator, "p2", true, None, T))
            .await
            .unwrap()
            .unwrap(),
        None
    );
}

async fn refused_write_rolls_back_before_next_observation(store: Store) {
    let held = Held::new(store.shared());
    held.refuse_after_work.store(true, Ordering::SeqCst);
    held.release.add_permits(1);
    held.receipt.add_permits(1);
    let evaluator = persist::Evaluator::new(Arc::new(held), principal());
    assert_eq!(
        Kind::Disk
            .evaluate(&evaluator, true, T)
            .await
            .unwrap_err()
            .to_string(),
        "test rollback"
    );
    assert_eq!(
        disk(&evaluator, DiskSubject::DataDirectory, space(6), T + 1)
            .await
            .unwrap(),
        None
    );
    assert!(rows(store.port(), "").await.is_empty());
}

async fn two_evaluations_of_one_condition_open_one_item(store: Store) {
    let evaluator = store.evaluator();
    for kind in KINDS {
        let (first, second) = tokio::join!(
            kind.evaluate(&evaluator, true, T),
            kind.evaluate(&evaluator, true, T),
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
    // Open and resolve an intervening row past the first page while the
    // evaluator is waiting to write from its empty sighting.
    let (stale, opened) = interleaved(&store, Kind::Dispatch, true, T, async {
        s.transaction(caller(PROJECT), Lane::Maintenance, |unit| {
            let opened = unit.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 2,
                    oldest_waiting_at: 0,
                },
                T,
            )?;
            unit.resolve_attention(
                opened.id,
                opened.revision,
                ResolutionReason::DispatchEnabled,
                T + 1,
            )
        })
        .await
        .unwrap()
    })
    .await;
    assert_eq!(opened.id, MAX_ATTENTION_PAGE as u64 + 1);
    assert!(
        matches!(stale, Err(StoreError::InvalidAttention(message)) if message == "observation is out of date")
    );
    let evaluator = store.evaluator();
    let again = Kind::Dispatch
        .evaluate(&evaluator, true, T + 3)
        .await
        .unwrap();
    assert_eq!(again.map(|r| r.id), Some(opened.id + 1));
}

/// The inactive paging handler's rows and filtered total use the same
/// snapshot, including when a concurrent commit removes its cursor's tail.
async fn a_page_cursor_promises_an_open_item_in_the_same_snapshot(store: Store) {
    let s = store.port();
    let total = MAX_ATTENTION_PAGE as u64 + 1;
    s.transaction(caller(""), Lane::Maintenance, move |unit| {
        for n in 1..=total {
            let subject = DiskSubject::ProjectWorkspaces {
                project: format!("p{n}"),
            };
            unit.open_attention(
                &AttentionFacts::DiskFloor {
                    subject,
                    free_bytes: 1,
                    floor_bytes: 2,
                },
                T,
            )?;
        }
        Ok(())
    })
    .await
    .unwrap();

    let before = s.read(caller("")).await.unwrap();
    let first = attention_page::execute(
        before.as_ref(),
        AttentionFilter::Open,
        None,
        MAX_ATTENTION_PAGE,
        true,
    )
    .await
    .unwrap();
    assert_eq!(first.page.items.len(), MAX_ATTENTION_PAGE);
    assert_eq!(first.total, Some(total));
    let cursor = first.page.next.expect("one open item is past the page");

    // The only item past the cursor is resolved between the two reads.
    s.transaction(caller(""), Lane::Maintenance, move |unit| {
        let row = unit.get_attention(total)?.expect("seeded row");
        unit.resolve_attention(
            total,
            row.revision,
            ResolutionReason::DiskSpaceRecovered,
            T + 1,
        )
    })
    .await
    .unwrap();

    let last = attention_page::execute(
        before.as_ref(),
        AttentionFilter::Open,
        Some(&cursor),
        MAX_ATTENTION_PAGE,
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        last.page.items.iter().map(|r| r.id).collect::<Vec<_>>(),
        [total]
    );
    assert!(last.page.next.is_none());
    assert_eq!(last.total, Some(total));

    // The same cursor in a new snapshot has an empty tail and a smaller total.
    let fresh = s.read(caller("")).await.unwrap();
    let last = attention_page::execute(
        fresh.as_ref(),
        AttentionFilter::Open,
        Some(&cursor),
        MAX_ATTENTION_PAGE,
        true,
    )
    .await
    .unwrap();
    assert!(last.page.items.is_empty());
    assert!(last.page.next.is_none());
    assert_eq!(last.total, Some(total - 1));
}

/// SQLite reports an unknown outcome after it really committed, or really
/// rolled back. Each case runs both kinds, each on a database of its own.
mod sqlite_hides_the_commit_receipt {
    macro_rules! cases {
        ($($case:ident => $scenario:ident($fault:ident)),+ $(,)?) => {$(
            #[tokio::test]
            async fn $case() {
                for kind in super::KINDS {
                    let run = super::$scenario(kind, super::CommitFault::$fault);
                    tokio::time::timeout(3 * super::PATIENCE, run)
                        .await
                        .expect("an uncertain write never settled");
                }
            }
        )+};
    }

    cases!(
        an_open_that_committed_returns_the_staged_row
            => uncertain_open(CommittedUnknown),
        an_open_that_rolled_back_errs_and_the_next_sighting_opens_it
            => uncertain_open(RolledBackUnknown),
        a_recovery_that_committed_returns_the_staged_resolution
            => uncertain_recovery(CommittedUnknown),
        a_recovery_that_rolled_back_errs_and_leaves_the_row_open
            => uncertain_recovery(RolledBackUnknown),
        an_expiry_that_committed_errs_without_a_count_or_replay
            => uncertain_expiry(CommittedUnknown),
        an_expiry_that_rolled_back_errs_without_a_count_or_replay
            => uncertain_expiry(RolledBackUnknown),
    );
}

/// An evaluator whose submissions are counted (`arrived`) and whose evidence
/// answers are recorded. Both gates stand open.
fn watched(store: &Store) -> (Arc<Held>, persist::Evaluator) {
    let held = Arc::new(Held::new(store.shared()));
    held.release.add_permits(8);
    held.receipt.add_permits(8);
    let evaluator = persist::Evaluator::new(held.clone(), principal());
    (held, evaluator)
}

/// Item `id` exactly as a kind's first present observation at `at` stages it.
fn staged_open(kind: Kind, id: u64, at: i64) -> Attention {
    let facts = match kind {
        Kind::Disk => AttentionFacts::DiskFloor {
            subject: DiskSubject::DataDirectory,
            free_bytes: GIB,
            floor_bytes: 5 * GIB,
        },
        Kind::Dispatch => AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 2,
            oldest_waiting_at: 0,
        },
    };
    Attention {
        id,
        facts,
        opened_at: at,
        acknowledgement: None,
        resolution: None,
        revision: Revision::ONE,
    }
}

/// `open` exactly as a kind's recovery at `at` stages it.
fn staged_recovery(kind: Kind, open: &Attention, at: i64) -> Attention {
    Attention {
        resolution: Some(Resolution {
            reason: kind.recovery(),
            at,
        }),
        revision: open.revision.next().unwrap(),
        ..open.clone()
    }
}

/// The whole queue, read from the database after it is closed and reopened.
async fn assert_reopened_queue(store: Store, kind: Kind, expected: &[Attention]) {
    let store = store.reopen().await;
    assert_eq!(rows(store.port(), kind.scope()).await, expected, "{kind:?}");
}

async fn uncertain_open(kind: Kind, fault: CommitFault) {
    let committed = fault == CommitFault::CommittedUnknown;
    let (store, control) = Store::with_commit_faults();
    let (held, evaluator) = watched(&store);
    control.arm(fault).unwrap();

    let result = kind.evaluate(&evaluator, true, T).await;
    let mut queue = if committed {
        let staged = staged_open(kind, 1, T);
        assert_eq!(result.unwrap(), Some(staged.clone()), "{kind:?}");
        vec![staged]
    } else {
        assert!(result.is_err(), "{kind:?} {result:?}");
        vec![]
    };
    assert_eq!(rows(store.port(), kind.scope()).await, queue, "{kind:?}");
    // The answer shows the fault hit this write. One submission: no replay.
    assert_eq!(*held.answers.lock().unwrap(), [committed], "{kind:?}");
    assert_eq!(held.arrived.available_permits(), 1, "{kind:?}");

    let later = kind.evaluate(&evaluator, true, T + 2).await.unwrap();
    if committed {
        assert_eq!(later, None, "{kind:?}");
    } else {
        // The rolled back open used up no id.
        let opened = staged_open(kind, 1, T + 2);
        assert_eq!(later, Some(opened.clone()), "{kind:?}");
        queue.push(opened);
    }
    drop((held, evaluator));
    assert_reopened_queue(store, kind, &queue).await;
}

async fn uncertain_recovery(kind: Kind, fault: CommitFault) {
    let committed = fault == CommitFault::CommittedUnknown;
    let (store, control) = Store::with_commit_faults();
    let open = staged_open(kind, 1, T);
    let first = kind.evaluate(&store.evaluator(), true, T).await.unwrap();
    assert_eq!(first, Some(open.clone()), "{kind:?}");
    let (held, evaluator) = watched(&store);
    control.arm(fault).unwrap();

    let result = kind.evaluate(&evaluator, false, T + 1).await;
    let mut stored = if committed {
        let resolved = staged_recovery(kind, &open, T + 1);
        assert_eq!(result.unwrap(), Some(resolved.clone()), "{kind:?}");
        resolved
    } else {
        // The row exists under this id either way; only full equality with the
        // staged row tells a lost recovery from a committed one.
        assert!(result.is_err(), "{kind:?} {result:?}");
        open.clone()
    };
    assert_eq!(
        rows(store.port(), kind.scope()).await,
        [stored.clone()],
        "{kind:?}"
    );
    assert_eq!(*held.answers.lock().unwrap(), [committed], "{kind:?}");
    assert_eq!(held.arrived.available_permits(), 1, "{kind:?}");

    let later = kind.evaluate(&evaluator, false, T + 2).await.unwrap();
    if committed {
        assert_eq!(later, None, "{kind:?}");
    } else {
        stored = staged_recovery(kind, &open, T + 2);
        assert_eq!(later, Some(stored.clone()), "{kind:?}");
    }
    drop((held, evaluator));
    assert_reopened_queue(store, kind, &[stored]).await;
}

async fn uncertain_expiry(kind: Kind, fault: CommitFault) {
    let committed = fault == CommitFault::CommittedUnknown;
    let (store, control) = Store::with_commit_faults();
    let resolved = staged_recovery(kind, &staged_open(kind, 1, T), T + 1);
    let initial = store.evaluator();
    kind.evaluate(&initial, true, T).await.unwrap().unwrap();
    let recovered = kind.evaluate(&initial, false, T + 1).await.unwrap();
    assert_eq!(recovered, Some(resolved.clone()), "{kind:?}");
    drop(initial);
    let (held, evaluator) = watched(&store);
    control.arm(fault).unwrap();

    let result = evaluator.expire(kind.scope(), T + 2, 1).await;
    assert!(result.is_err(), "{kind:?} {result:?}");
    assert_eq!(held.arrived.available_permits(), 1, "{kind:?}");
    let mut queue = if committed { vec![] } else { vec![resolved] };
    assert_eq!(rows(store.port(), kind.scope()).await, queue, "{kind:?}");

    // The expiry gate is free again, and id 1 is not reused after deletion.
    let opened = staged_open(kind, 2, T + 3);
    let later = kind.evaluate(&evaluator, true, T + 3).await.unwrap();
    assert_eq!(later, Some(opened.clone()), "{kind:?}");
    queue.push(opened);
    drop((held, evaluator));
    assert_reopened_queue(store, kind, &queue).await;
}
