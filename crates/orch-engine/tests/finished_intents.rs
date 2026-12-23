//! The retention step of `intents.perform` over both stores: finished intents
//! leave seven days after they finished, in one bounded write a pass, while
//! pending intents and other projects stay.

use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use orch_core::Error;
use orch_core::store::intents::{DONE_RETENTION_MS, Intent, IntentPayload, MAX_ROWS};
use orch_core::store::leases::NewLease;
use orch_core::store::{
    Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Result, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_core::test_support::assert_hermetic;
use orch_engine::maintenance::finished_intents;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;

const P: &str = "p";
const OTHER: &str = "other";
const NOW: i64 = 1_700_000_000_000;
/// The latest completion time that is seven days old at `NOW`.
const EDGE: i64 = NOW - DONE_RETENTION_MS;

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn remove(n: usize) -> IntentPayload {
    IntentPayload::WorkspaceRemove {
        task: format!("t{n}"),
    }
}

/// Adds `count` intents at time 0 and finishes them at `done_at`, if given.
async fn seed(
    storage: &dyn Storage,
    project: &str,
    count: usize,
    done_at: Option<i64>,
) -> Vec<u64> {
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            let mut ids = Vec::with_capacity(count);
            for n in 0..count {
                let id = unit.add_intent(&remove(n), 0)?.id;
                if let Some(at) = done_at {
                    unit.finish_intent(id, at)?;
                }
                ids.push(id);
            }
            Ok(ids)
        })
        .await
        .unwrap()
}

/// A pending intent of every kind; the process kinds need the run's lease.
async fn seed_pending_of_every_kind(storage: &dyn Storage, project: &str) -> Vec<u64> {
    storage
        .transaction(owner(project), Lane::Claims, |unit| {
            let lease = NewLease {
                task: "leased".into(),
                agent: "agent-leased".into(),
                run: "run-leased".into(),
            };
            unit.claim_lease(&lease, 0)?;
            let run = lease.run;
            [
                IntentPayload::ProcessStart { run: run.clone() },
                IntentPayload::ProcessStop { run },
                remove(0),
                IntentPayload::BlobDelete {
                    hash: "0".repeat(64),
                },
            ]
            .iter()
            .map(|payload| Ok(unit.add_intent(payload, 0)?.id))
            .collect()
        })
        .await
        .unwrap()
}

/// The rows still stored under the given ids, in their order.
async fn rows(storage: &dyn Storage, project: &str, ids: &[u64]) -> Vec<Intent> {
    let snapshot = storage.read(owner(project)).await.unwrap();
    let mut rows = Vec::new();
    for &id in ids {
        rows.extend(snapshot.read_intent(id).await.unwrap());
    }
    rows
}

fn ids(rows: &[Intent]) -> Vec<u64> {
    rows.iter().map(|row| row.id).collect()
}

/// What the step asked of the store.
#[derive(Default)]
struct Seen {
    reads: usize,
    writes: Vec<(Caller, Lane)>,
    /// The next write runs its work and then fails, so the store rolls back.
    refuse: bool,
    /// A row whose presence the refused write checks after its work.
    watch: u64,
    /// Whether that row was already gone inside the unit that rolled back.
    gone_inside: Option<bool>,
}

struct Probe<'a> {
    inner: &'a dyn Storage,
    seen: std::sync::Arc<Mutex<Seen>>,
}

impl<'a> Probe<'a> {
    fn new(inner: &'a dyn Storage) -> Self {
        Self {
            inner,
            seen: std::sync::Arc::default(),
        }
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }
}

#[async_trait]
impl Storage for Probe<'_> {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        self.seen().reads += 1;
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
        let refuse = {
            let mut seen = self.seen();
            seen.writes.push((caller.clone(), lane));
            std::mem::take(&mut seen.refuse)
        };
        if !refuse {
            return self.inner.write(caller, lane, work).await;
        }
        let seen = self.seen.clone();
        self.inner
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    let mut seen = seen.lock().unwrap();
                    seen.gone_inside = Some(unit.get_intent(seen.watch)?.is_none());
                    Err(StoreError::Backend(Error::other("synthetic refusal")))
                }),
            )
            .await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: std::sync::Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.seen().writes.push((caller.clone(), lane));
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

async fn only_finished_intents_seven_days_old_leave_the_callers_project(storage: &dyn Storage) {
    // The same ids in both projects, so a delete by id alone would show.
    let mut projects = Vec::new();
    for project in [P, OTHER] {
        let pending = seed_pending_of_every_kind(storage, project).await;
        let older = seed(storage, project, 1, Some(EDGE - 1)).await[0];
        let edge = seed(storage, project, 1, Some(EDGE)).await[0];
        let younger = seed(storage, project, 1, Some(EDGE + 1)).await[0];
        let fresh = seed(storage, project, 1, Some(NOW)).await[0];
        let mut all = pending.clone();
        all.extend([older, edge, younger, fresh]);
        let before = rows(storage, project, &all).await;
        assert_eq!(before.len(), 8);
        projects.push((all, before, pending, younger, fresh));
    }
    let (all, before, pending, younger, fresh) = projects.remove(0);
    let (other_all, other_before, ..) = projects.remove(0);
    assert_eq!(all, other_all);

    assert_eq!(
        finished_intents::delete(storage, owner(P), NOW)
            .await
            .unwrap(),
        2
    );
    let mut kept = pending.clone();
    kept.extend([younger, fresh]);
    let after = rows(storage, P, &all).await;
    assert_eq!(ids(&after), kept);
    assert!(after.iter().all(|row| before.contains(row)));
    assert_eq!(rows(storage, OTHER, &all).await, other_before);

    // One millisecond later the next one is old enough.
    assert_eq!(
        finished_intents::delete(storage, owner(P), NOW + 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        finished_intents::delete(storage, owner(P), NOW + 1)
            .await
            .unwrap(),
        0
    );
    kept.retain(|&id| id != younger);
    assert_eq!(ids(&rows(storage, P, &all).await), kept);
    assert_eq!(rows(storage, OTHER, &all).await, other_before);
}

async fn a_backlog_leaves_in_one_bounded_write_a_pass(storage: &dyn Storage) {
    assert_eq!(MAX_ROWS, 1_000);
    // Pending and young rows below the backlog must not use up a pass.
    let mut kept = seed(storage, P, 3, None).await;
    kept.extend(seed(storage, P, 1, Some(NOW)).await);
    let backlog = seed(storage, P, 2 * MAX_ROWS + 1, Some(EDGE)).await;
    kept.extend(seed(storage, P, 1, None).await);
    let mut all = kept.clone();
    all.extend(&backlog);
    all.sort();

    let probe = Probe::new(storage);
    let mut left = &backlog[..];
    for expected in [MAX_ROWS, MAX_ROWS, 1, 0] {
        let deleted = finished_intents::delete(&probe, owner(P), NOW)
            .await
            .unwrap();
        assert_eq!(deleted, expected);
        // Lowest ids first.
        left = &left[expected..];
        let mut stored = kept.clone();
        stored.extend(left);
        stored.sort();
        assert_eq!(ids(&rows(storage, P, &all).await), stored);
    }
    let seen = probe.seen();
    let maintenance = (owner(P), Lane::Maintenance);
    assert_eq!(seen.writes, vec![maintenance; 4]);
    assert_eq!(seen.reads, 0);
}

async fn a_pass_that_does_not_commit_keeps_every_row_for_the_next_one(storage: &dyn Storage) {
    let pending = seed(storage, P, 1, None).await;
    let finished = seed(storage, P, 3, Some(EDGE)).await;
    let mut all = pending.clone();
    all.extend(&finished);
    let before = rows(storage, P, &all).await;

    let probe = Probe::new(storage);
    {
        let mut seen = probe.seen();
        seen.refuse = true;
        seen.watch = finished[0];
    }
    let refused = finished_intents::delete(&probe, owner(P), NOW).await;
    assert!(
        matches!(refused, Err(StoreError::Backend(_))),
        "{refused:?}"
    );
    // The unit had deleted the row, so this was a rollback and not a no-op.
    assert_eq!(probe.seen().gone_inside, Some(true));
    assert_eq!(rows(storage, P, &all).await, before);

    assert_eq!(
        finished_intents::delete(&probe, owner(P), NOW)
            .await
            .unwrap(),
        3
    );
    assert_eq!(ids(&rows(storage, P, &all).await), pending);
}

fn sqlite(root: &std::path::Path) -> SqliteStorage {
    assert_hermetic(root);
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
    SqliteStorage::open(std::sync::Arc::new(data), StorageOptions::default()).unwrap()
}

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            use super::*;

            #[tokio::test]
            async fn on_files() {
                let root = tempfile::tempdir().unwrap();
                assert_hermetic(root.path());
                super::$scenario(&FileStorage::new(root.path())).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                let root = tempfile::tempdir().unwrap();
                let storage = sqlite(root.path());
                super::$scenario(&storage).await;
                storage.close().await.unwrap();
            }
        }
    )+};
}

on_both_stores!(
    only_finished_intents_seven_days_old_leave_the_callers_project,
    a_backlog_leaves_in_one_bounded_write_a_pass,
    a_pass_that_does_not_commit_keeps_every_row_for_the_next_one,
);
