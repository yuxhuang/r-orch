//! New work under the disk floor (R85), over synthetic filesystem observations.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_core::store::attention::DiskSubject;
use orch_core::store::{Entity, EntityKind, StoreError, UnitOfWork};
use orch_engine::disk_floor::FilesystemSpace;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;

use crate::ops::authorization::session::{Authenticated, Served, enter_staging};
use crate::ops::authorization::tests::{
    PROJECT, assert_refused, authority, owner, session, worker,
};
use crate::ops::protocol3::{Executed, dispatch_admitted_change, get_versioned};

const NOW: i64 = 1_768_003_200_000;
/// The floor of a filesystem too small for its 5% to matter.
const SMALL_FLOOR: u64 = 5 << 30;
const LARGE_TOTAL: u64 = 1000 << 30;
/// 5% of [`LARGE_TOTAL`].
const LARGE_FLOOR: u64 = 50 << 30;

const NEW_WORK: [(&str, &str); 3] = [
    ("task.create", r#"{"title":"synthetic"}"#),
    ("goal.create", r#"{"title":"synthetic"}"#),
    (
        "attachment.stage_image",
        r#"{"input_transfer":"xfr_1","format":"png"}"#,
    ),
];

fn space(available_bytes: u64, total_bytes: u64) -> FilesystemSpace {
    FilesystemSpace {
        available_bytes,
        total_bytes,
    }
}

fn healthy() -> FilesystemSpace {
    space(SMALL_FLOOR, SMALL_FLOOR)
}

fn low() -> FilesystemSpace {
    space(SMALL_FLOOR - 1, SMALL_FLOOR)
}

/// The observation of each filesystem. `None` is a measurement that failed.
#[derive(Clone, Copy)]
struct Disks {
    data: Option<FilesystemSpace>,
    workspaces: Option<FilesystemSpace>,
}

const PROBE_ERROR: &str = "synthetic probe failure at /synthetic/private/path";

impl Disks {
    fn both(observed: FilesystemSpace) -> Self {
        Self {
            data: Some(observed),
            workspaces: Some(observed),
        }
    }

    fn sample(self) -> impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError> {
        async move |subject| {
            let observed = match subject {
                DiskSubject::DataDirectory => self.data,
                DiskSubject::ProjectWorkspaces { project } => {
                    assert_eq!(project, PROJECT, "the served project's workspaces");
                    self.workspaces
                }
            };
            observed.ok_or_else(|| orch_core::Error::other(PROBE_ERROR).into())
        }
    }
}

/// For a call that must take no observation.
async fn unsampled(subject: DiskSubject) -> Result<FilesystemSpace, StoreError> {
    panic!("measured {subject:?}");
}

fn frame(op: &str, args: &str, key: &str) -> RequestFrame3 {
    let key = match op {
        "attachment.stage_image" => String::new(),
        _ => format!(r#""key":"synthetic-request-key-{key}","#),
    };
    RequestFrame3::parse(&format!(
        r#"{{"id":1,{key}"req":{{"op":"{op}","args":{args}}}}}"#
    ))
    .expect("a valid frame")
}

fn sqlite() -> (SqliteStorage, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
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
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    (storage, root)
}

/// Stores the context entry `name`, so that an effect can be looked for.
fn creating(
    runs: &Arc<AtomicUsize>,
    name: &str,
) -> impl FnOnce(&mut dyn UnitOfWork) -> Result<String, StoreError> + Send + 'static {
    let (runs, name) = (Arc::clone(runs), name.to_owned());
    move |unit| {
        runs.fetch_add(1, Ordering::SeqCst);
        unit.create(Entity::Context(ContextEntry {
            key: name.clone(),
            value: "made".into(),
            created_at: iso_from_epoch_ms(NOW),
            updated_at: iso_from_epoch_ms(NOW),
            ttl_ms: None,
            expires_at: None,
        }))?;
        Ok(format!(r#""{name}""#))
    }
}

async fn stored(storage: &SqliteStorage, name: &str) -> bool {
    get_versioned(storage, owner(PROJECT), EntityKind::Context, name)
        .await
        .unwrap()
        .is_some()
}

async fn change(
    storage: &SqliteStorage,
    request: &RequestFrame3,
    disks: Disks,
    runs: &Arc<AtomicUsize>,
    name: &str,
) -> Result<Executed, ErrorBody> {
    let (caller, cli) = (
        owner(PROJECT),
        session(CallerKind::Cli, SessionMode::Normal),
    );
    dispatch_admitted_change(
        storage,
        &authority(&caller, &cli),
        request,
        NOW,
        disks.sample(),
        creating(runs, name),
    )
    .await
}

#[track_caller]
fn assert_below_floor<T: std::fmt::Debug>(result: Result<T, ErrorBody>, what: &str) {
    assert_eq!(
        result.expect_err(what),
        ErrorBody::new(
            ErrorCode::QuotaExceeded,
            "free disk space is below the floor",
            Execution::NotExecuted,
        ),
        "{what}"
    );
}

#[track_caller]
fn assert_unmeasured<T: std::fmt::Debug>(result: Result<T, ErrorBody>, what: &str) {
    assert_eq!(
        result.expect_err(what),
        ErrorBody::new(
            ErrorCode::General,
            "free disk space cannot be measured",
            Execution::NotExecuted,
        ),
        "{what}"
    );
}

fn low_and_unmeasured(short: FilesystemSpace) -> [Disks; 2] {
    [
        Disks {
            data: Some(short),
            workspaces: None,
        },
        Disks {
            data: None,
            workspaces: Some(short),
        },
    ]
}

#[tokio::test]
async fn a_proven_shortage_wins_over_a_failed_measurement_for_fresh_keys() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let mut case = 0;
    for (op, args) in &NEW_WORK[..2] {
        for short in [low(), space(LARGE_FLOOR - 1, LARGE_TOTAL)] {
            for disks in low_and_unmeasured(short) {
                case += 1;
                let tag = format!("{case:04}");
                let request = frame(op, args, &tag);

                assert_below_floor(change(&storage, &request, disks, &runs, &tag).await, op);
                assert_eq!(runs.load(Ordering::SeqCst), 0);
                assert!(!stored(&storage, &tag).await);

                let retried = change(&storage, &request, Disks::both(healthy()), &runs, &tag)
                    .await
                    .unwrap();
                assert_eq!(retried, Executed::Applied(format!(r#""{tag}""#)));
                assert_eq!(runs.swap(0, Ordering::SeqCst), 1);
            }
        }
    }
}

#[tokio::test]
async fn new_work_under_either_floor_is_refused_before_any_effect() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let short = [
        ("5 GiB floor", low()),
        ("5% floor", space(LARGE_FLOOR - 1, LARGE_TOTAL)),
        ("5 GiB free of 1000 GiB", space(SMALL_FLOOR, LARGE_TOTAL)),
    ];
    let mut case = 0;
    for (op, args) in NEW_WORK {
        for (floor, observed) in short {
            for (which, disks) in [
                (
                    "data",
                    Disks {
                        data: Some(observed),
                        workspaces: Some(healthy()),
                    },
                ),
                (
                    "workspaces",
                    Disks {
                        data: Some(healthy()),
                        workspaces: Some(observed),
                    },
                ),
                ("both", Disks::both(observed)),
            ] {
                case += 1;
                let what = format!("{op}, {floor}, {which}");
                let name = format!("effect-{case}");
                let request = frame(op, args, &format!("{case:04}"));

                let refused = change(&storage, &request, disks, &runs, &name).await;

                assert_below_floor(refused, &what);
                assert_eq!(runs.load(Ordering::SeqCst), 0, "{what}: the change ran");
                assert!(!stored(&storage, &name).await, "{what}: a row was stored");
                // Had the refusal stored the key, this would be a replay.
                let later = change(&storage, &request, Disks::both(healthy()), &runs, &name)
                    .await
                    .unwrap();
                assert_eq!(later, Executed::Applied(format!(r#""{name}""#)), "{what}");
                assert_eq!(runs.swap(0, Ordering::SeqCst), 1, "{what}");
            }
        }
    }
}

#[tokio::test]
async fn free_space_equal_to_the_floor_admits_new_work() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let mut case = 0;
    for (op, args) in NEW_WORK {
        for observed in [healthy(), space(LARGE_FLOOR, LARGE_TOTAL)] {
            case += 1;
            let name = format!("effect-{case}");
            let request = frame(op, args, &format!("{case:04}"));
            let done = change(&storage, &request, Disks::both(observed), &runs, &name).await;
            assert_eq!(done, Ok(Executed::Applied(format!(r#""{name}""#))), "{op}");
            assert!(stored(&storage, &name).await, "{op}");
        }
    }
}

#[tokio::test]
async fn new_work_is_refused_when_a_filesystem_cannot_be_measured() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let both = Disks::both(healthy());
    let request = frame("task.create", r#"{"title":"synthetic"}"#, "0001");
    for (which, disks) in [
        ("data", Disks { data: None, ..both }),
        (
            "workspaces",
            Disks {
                workspaces: None,
                ..both
            },
        ),
    ] {
        // The whole body is compared, so no probe text or path is in it.
        assert_unmeasured(
            change(&storage, &request, disks, &runs, "effect").await,
            which,
        );
    }
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    assert!(!stored(&storage, "effect").await);
    let retried = change(&storage, &request, both, &runs, "effect").await;
    assert_eq!(retried, Ok(Executed::Applied(r#""effect""#.into())));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_stored_key_is_answered_under_the_floor() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let request = frame("task.create", r#"{"title":"synthetic"}"#, "0001");
    change(&storage, &request, Disks::both(healthy()), &runs, "effect")
        .await
        .unwrap();

    let unknown = Disks {
        data: None,
        workspaces: None,
    };
    for disks in [Disks::both(low()), unknown] {
        let again = change(&storage, &request, disks, &runs, "effect").await;
        assert_eq!(again, Ok(Executed::Replayed(Some(r#""effect""#.into()))));
    }
    let other = frame("task.create", r#"{"title":"another"}"#, "0001");
    let conflict = change(&storage, &other, Disks::both(low()), &runs, "effect")
        .await
        .unwrap_err();
    assert_eq!(
        (conflict.code, conflict.execution),
        (ErrorCode::Conflict, Execution::NotExecuted)
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn work_that_exists_is_unaffected_and_takes_no_measurement() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let (caller, cli) = (
        owner(PROJECT),
        session(CallerKind::Cli, SessionMode::Normal),
    );
    for (case, (op, args)) in [
        ("task.assign", r#"{"id":"tsk_1","agent_id":"agt_1"}"#),
        ("task.cancel", r#"{"id":"tsk_1"}"#),
        ("task.review_complete", r#"{"id":"tsk_1"}"#),
        ("goal.status", r#"{"id":"goal_1","status":"paused"}"#),
        ("context.set", r#"{"key":"k","value":"v"}"#),
        ("context.delete", r#"{"key":"k"}"#),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("effect-{case}");
        let done = dispatch_admitted_change(
            &storage,
            &authority(&caller, &cli),
            &frame(op, args, &format!("{case:04}")),
            NOW,
            unsampled,
            creating(&runs, &name),
        )
        .await;
        assert_eq!(done, Ok(Executed::Applied(format!(r#""{name}""#))), "{op}");
    }
}

#[tokio::test]
async fn a_change_that_fails_keeps_its_own_error() {
    let (storage, _root) = sqlite();
    let (caller, cli) = (
        owner(PROJECT),
        session(CallerKind::Cli, SessionMode::Normal),
    );
    let failed = dispatch_admitted_change(
        &storage,
        &authority(&caller, &cli),
        &frame("task.create", r#"{"title":"synthetic"}"#, "0001"),
        NOW,
        Disks::both(healthy()).sample(),
        |_: &mut dyn UnitOfWork| Err(StoreError::InvalidPage("synthetic".into())),
    )
    .await
    .unwrap_err();
    assert_eq!(failed.code, ErrorCode::InvalidArguments);
    assert_eq!(failed.execution, Execution::NotExecuted);
}

#[tokio::test]
async fn a_refused_caller_is_not_measured() {
    let (storage, _root) = sqlite();
    let runs = Arc::new(AtomicUsize::new(0));
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    for (caller, from) in [(worker(), &cli), (owner(PROJECT), &read_only)] {
        assert_refused(
            dispatch_admitted_change(
                &storage,
                &authority(&caller, from),
                &frame("task.create", r#"{"title":"synthetic"}"#, "0001"),
                NOW,
                unsampled,
                creating(&runs, "effect"),
            )
            .await,
        );
    }
    assert_eq!(runs.load(Ordering::SeqCst), 0);
}

/// Stage through the session entry, counting how often the writing part ran.
async fn stage(
    caller: orch_core::store::Caller,
    request: &RequestFrame3,
    sample: impl AsyncFnMut(DiskSubject) -> Result<FilesystemSpace, StoreError>,
    opened: &Cell<usize>,
) -> Result<(), ErrorBody> {
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let authenticated = Authenticated {
        session_id: connection.session_id,
        caller,
        lease: None,
    };
    let served = Served {
        project: PROJECT,
        lease: None,
        now_ms: NOW,
    };
    enter_staging(
        &served,
        &connection,
        Some(&authenticated),
        &request.req,
        sample,
        |_| opened.set(opened.get() + 1),
    )
    .await
}

#[tokio::test]
async fn attachment_staging_opens_only_above_both_floors() {
    let request = frame(
        "attachment.stage_image",
        r#"{"input_transfer":"xfr_1","format":"png"}"#,
        "",
    );
    let opened = Cell::new(0);
    for short in [low(), space(LARGE_FLOOR - 1, LARGE_TOTAL)] {
        for disks in [
            Disks {
                data: Some(short),
                workspaces: Some(healthy()),
            },
            Disks {
                data: Some(healthy()),
                workspaces: Some(short),
            },
        ] {
            let refused = stage(owner(PROJECT), &request, disks.sample(), &opened).await;
            assert_below_floor(refused, "staging");
        }
    }
    for short in [low(), space(LARGE_FLOOR - 1, LARGE_TOTAL)] {
        for disks in low_and_unmeasured(short) {
            let refused = stage(owner(PROJECT), &request, disks.sample(), &opened).await;
            assert_below_floor(refused, "staging with one failed measurement");
        }
    }
    let unknown = Disks {
        data: None,
        ..Disks::both(healthy())
    };
    assert_unmeasured(
        stage(owner(PROJECT), &request, unknown.sample(), &opened).await,
        "staging",
    );
    assert_eq!(opened.get(), 0);

    for observed in [healthy(), space(LARGE_FLOOR, LARGE_TOTAL)] {
        let disks = Disks::both(observed);
        stage(owner(PROJECT), &request, disks.sample(), &opened)
            .await
            .unwrap();
    }
    assert_eq!(opened.get(), 2);
}

#[tokio::test]
async fn the_staging_entry_measures_only_an_admitted_staging_call() {
    let opened = Cell::new(0);
    let stage_image = frame(
        "attachment.stage_image",
        r#"{"input_transfer":"xfr_1","format":"png"}"#,
        "",
    );
    assert_refused(stage(worker(), &stage_image, unsampled, &opened).await);

    // Task creation replays a stored key, which this entry could not.
    let create = frame("task.create", r#"{"title":"synthetic"}"#, "0001");
    let other = stage(owner(PROJECT), &create, unsampled, &opened)
        .await
        .unwrap_err();
    assert_eq!(
        (other.code, other.execution),
        (ErrorCode::InvalidArguments, Execution::NotExecuted)
    );
    assert_eq!(opened.get(), 0);
}
