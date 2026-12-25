//! List 2, T19: the `dispatch_off_with_work` warning over what the joined owner
//! leaves stored, and the answer when that warning cannot be read.
//!
//! The joined surface serves no attention read and wires no evaluator. Each
//! scenario starts and stops the joined owner, then runs the inactive evaluator
//! and pager over the directory it released. Nothing is shown to a user, and
//! dispatch stays saved off.

use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use orch_core::store::attention::{
    Attention, AttentionFacts, AttentionFilter, Resolution, ResolutionReason, Severity,
};
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
    StoreError,
};
use orch_domain::TaskStatus;
use orch_engine::attention::WaitingWork;
use orch_engine::attention::persist::Evaluator;
use orch_engine::attention_page;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};

use super::{ServedProject, holder, start, stop_and_reopen, within};

// The creation time the fixture seed gives its one task.
const SEEDED_AT: &str = "2026-01-01T00:00:00.000Z";
const SEEDED_AT_MS: i64 = 1_767_225_600_000;
// R83.
const TEN_MINUTES_MS: i64 = 10 * 60 * 1000;
const DUE_MS: i64 = SEEDED_AT_MS + TEN_MINUTES_MS;

struct Stopped {
    _root: tempfile::TempDir,
    data: PathBuf,
    caller: Caller,
}

/// The joined owner starts over one seeded task with dispatch saved off, stops
/// and releases its directory.
async fn stopped_owner() -> Stopped {
    let root = tempfile::tempdir().expect("a temporary project root");
    std::fs::create_dir(root.path().join(".orchestry"))
        .expect("the project marker directory is created");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let runtime = start(root.path(), &data, &served).await;
    stop_and_reopen(runtime, &data).await;
    Stopped {
        _root: root,
        data,
        caller: Caller {
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
            project: served.key,
        },
    }
}

fn open_storage(data: &Path) -> SqliteStorage {
    SqliteStorage::open(
        Arc::new(DataDir::acquire(data, &holder()).expect("no one else holds the data directory")),
        StorageOptions::default(),
    )
    .expect("the released fixture database opens")
}

fn evaluator(storage: &SqliteStorage, caller: &Caller) -> Evaluator {
    Evaluator::new(Arc::new(storage.clone()), caller.principal.clone())
}

/// The evaluator's inputs, read from stored rows. Only the clock is supplied.
/// No product sampler exists, so this fixture's eligibility rule is "every todo
/// task", waiting since its stored creation time.
async fn sample_inputs(
    storage: &SqliteStorage,
    caller: &Caller,
    now_ms: i64,
) -> store::Result<(bool, Option<WaitingWork>, i64)> {
    let enabled = storage
        .saved_dispatch(caller.clone())?
        .load()
        .await?
        .expect("the fixture saved a dispatch state");
    assert!(!enabled, "dispatch stays off");
    let todo = storage
        .read(caller.clone())
        .await?
        .list(
            &Filter::Tasks {
                status: Some(TaskStatus::Todo),
                goal: None,
            },
            &PageRequest::default(),
        )
        .await?;
    assert_eq!(todo.next_cursor, None, "one page holds the fixture");
    for record in &todo.items {
        let Entity::Task(task) = &record.entity else {
            panic!("a task list returned another family");
        };
        assert_eq!(task.created_at, SEEDED_AT);
    }
    let waiting = NonZeroU64::new(todo.items.len() as u64).map(|tasks| WaitingWork {
        tasks,
        oldest_waiting_at: SEEDED_AT_MS,
    });
    Ok((enabled, waiting, now_ms))
}

async fn evaluate(
    evaluator: &Evaluator,
    storage: &SqliteStorage,
    caller: &Caller,
    now_ms: i64,
) -> store::Result<Option<Attention>> {
    evaluator
        .dispatch_off(&caller.project, async || {
            sample_inputs(storage, caller, now_ms).await
        })
        .await
}

/// The served project's open items and their total, from one snapshot.
async fn open_queue(
    storage: &SqliteStorage,
    caller: &Caller,
) -> store::Result<(Vec<Attention>, Option<u64>)> {
    let snapshot = storage.read(caller.clone()).await?;
    let read =
        attention_page::execute(snapshot.as_ref(), AttentionFilter::Open, None, 10, true).await?;
    Ok((read.page.items, read.total))
}

async fn exercise_ten_minute_boundary() {
    let owner = stopped_owner().await;
    let storage = open_storage(&owner.data);
    let evaluator = evaluator(&storage, &owner.caller);

    let early = evaluate(&evaluator, &storage, &owner.caller, DUE_MS - 1)
        .await
        .expect("evaluation before ten minutes succeeds");
    assert_eq!(early, None, "not yet ten minutes");
    assert_eq!(
        open_queue(&storage, &owner.caller)
            .await
            .expect("the open queue is readable"),
        (Vec::new(), Some(0))
    );

    let opened = evaluate(&evaluator, &storage, &owner.caller, DUE_MS)
        .await
        .expect("evaluation at ten minutes succeeds")
        .expect("the warning is due at ten minutes");
    assert_eq!(
        opened.facts,
        AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 1,
            oldest_waiting_at: SEEDED_AT_MS,
        }
    );
    assert_eq!(opened.facts.severity(), Severity::Warning);
    assert_eq!(
        open_queue(&storage, &owner.caller)
            .await
            .expect("the open queue is readable"),
        (vec![opened], Some(1))
    );

    evaluator.retire().await;
    storage
        .close()
        .await
        .expect("the evaluator's storage closes");
}

async fn exercise_cancelled_work() {
    let owner = stopped_owner().await;
    let storage = open_storage(&owner.data);
    let evaluator = evaluator(&storage, &owner.caller);
    let opened = evaluate(&evaluator, &storage, &owner.caller, DUE_MS)
        .await
        .expect("evaluation at ten minutes succeeds")
        .expect("the warning is due at ten minutes");

    storage
        .transaction(owner.caller.clone(), Lane::Maintenance, |unit| {
            let record = unit
                .get(EntityKind::Task, "tsk_session")?
                .expect("the seeded task");
            let Entity::Task(mut task) = record.entity else {
                panic!("a task read returned another family");
            };
            task.status = TaskStatus::Cancelled;
            unit.update(Entity::Task(task), record.revision)?;
            Ok(())
        })
        .await
        .expect("the fixture task is cancelled through storage");

    let resolved = evaluate(&evaluator, &storage, &owner.caller, DUE_MS + 1)
        .await
        .expect("evaluation after the cancellation succeeds")
        .expect("no waiting work remains");
    assert_eq!(resolved.id, opened.id);
    assert_eq!(
        resolved.resolution,
        Some(Resolution {
            reason: ResolutionReason::NoDispatchableWork,
            at: DUE_MS + 1,
        })
    );
    assert_eq!(
        open_queue(&storage, &owner.caller)
            .await
            .expect("the open queue is readable"),
        (Vec::new(), Some(0))
    );

    evaluator.retire().await;
    storage
        .close()
        .await
        .expect("the evaluator's storage closes");
}

/// Rename one field of the stored facts, at the same length, with no connection
/// open. Pages, indexes and the column's check stay valid, so only the typed
/// read can refuse the row.
async fn damage_stored_warning(data: &Path) {
    const STORED: &[u8] = b"\"waiting_tasks\":";
    const DAMAGED: &[u8] = b"\"waiting_taskz\":";

    // Put every committed page in the database file before dropping the log.
    let storage = open_storage(data);
    let checkpoint = storage
        .checkpoint()
        .await
        .expect("the write-ahead log checkpoints");
    assert_eq!(
        checkpoint.checkpointed_frames, checkpoint.log_frames,
        "partial checkpoint"
    );
    storage
        .close()
        .await
        .expect("the checkpointed storage closes");
    for sidecar in ["orch.db-wal", "orch.db-shm"] {
        match std::fs::remove_file(data.join(sidecar)) {
            Ok(()) => {}
            Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{sidecar}"),
        }
    }

    let database = data.join("orch.db");
    let mut bytes = std::fs::read(&database).expect("the closed database file is readable");
    let found: Vec<usize> = bytes
        .windows(STORED.len())
        .enumerate()
        .filter(|(_, window)| *window == STORED)
        .map(|(at, _)| at)
        .collect();
    assert!(!found.is_empty(), "the warning is in the database file");
    for at in found {
        bytes[at..at + DAMAGED.len()].copy_from_slice(DAMAGED);
    }
    std::fs::write(&database, bytes).expect("the damaged database file is written back");
}

async fn exercise_unreadable_warning() {
    let owner = stopped_owner().await;
    let storage = open_storage(&owner.data);
    let first = evaluator(&storage, &owner.caller);
    let opened = evaluate(&first, &storage, &owner.caller, DUE_MS)
        .await
        .expect("evaluation at ten minutes succeeds")
        .expect("the warning is due at ten minutes");
    // The same reader answers before the damage, so its refusal below is not vacuous.
    assert_eq!(
        open_queue(&storage, &owner.caller)
            .await
            .expect("the undamaged queue is readable"),
        (vec![opened], Some(1))
    );
    first.retire().await;
    drop(first);
    storage.close().await.expect("the undamaged storage closes");

    damage_stored_warning(&owner.data).await;

    let storage = open_storage(&owner.data);
    let read = open_queue(&storage, &owner.caller).await;
    assert!(
        matches!(&read, Err(StoreError::InvalidAttention(why))
            if why.starts_with("damaged stored attention")),
        "an unreadable queue is not an empty one: {read:?}"
    );
    let second = evaluator(&storage, &owner.caller);
    let mut samples = 0;
    let evaluated = second
        .dispatch_off(&owner.caller.project, async || {
            samples += 1;
            sample_inputs(&storage, &owner.caller, DUE_MS).await
        })
        .await;
    assert!(
        matches!(&evaluated, Err(StoreError::InvalidAttention(why))
            if why.starts_with("damaged stored attention")),
        "{evaluated:?}"
    );
    assert_eq!(samples, 0, "no decision is taken over an unreadable queue");

    second.retire().await;
    storage.close().await.expect("the damaged storage closes");
}

#[test]
fn off_dispatch_warning_is_absent_before_ten_minutes_and_open_at_ten() {
    within(exercise_ten_minute_boundary);
}

#[test]
fn off_dispatch_warning_resolves_once_the_waiting_task_is_cancelled() {
    within(exercise_cancelled_work);
}

#[test]
fn unreadable_stored_warning_is_an_error_and_never_an_empty_queue() {
    within(exercise_unreadable_warning);
}
