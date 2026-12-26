//! The owner's read of the last scheduler tick (R57), **inactive**: `metrics.get`
//! is not registered, no connection reaches this and nothing in the daemon runs a
//! recorded tick yet. The inactive session entry composes it.
//!
//! It adds no rule of its own. [`authorize`] decides under
//! [`DaemonOperation::ReadMetrics`] (R52 to R54), and only an admitted call reads
//! the recorder.

use orch_engine::scheduler::metrics::TickSample;
use orch_proto::error::ErrorBody;

use super::authorization::{Authority, DaemonOperation, Subject, authorize};

/// The sample of the last recorded tick, or `None` before the first. `last`
/// reads the recorder; a refused caller's `last` is never called.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "inactive until metrics.get is registered")
)]
pub(super) fn read_last_tick<'a>(
    authority: &Authority<'_>,
    last: impl FnOnce() -> Option<&'a TickSample>,
) -> Result<Option<&'a TickSample>, ErrorBody> {
    authorize(authority, Subject::Daemon(DaemonOperation::ReadMetrics))?;
    Ok(last())
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use orch_core::store::leases::Lease;
    use orch_core::store::{Caller, Entity, Lane, Principal, Storage, StorageExt};
    use orch_domain::{Task, TaskStatus};
    use orch_engine::scheduler::LegacyScheduler;
    use orch_engine::scheduler::metrics::{MonotonicClock, TickRecorder};
    use orch_engine::scheduler::stored::{MeasuredTick, TickSettings};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::v2::FileStorage;
    use orch_proto::error::{ErrorCode, Execution};
    use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};

    use super::super::OpContext;
    use super::super::authorization::LeaseState;
    use super::*;

    fn caller(principal: Principal, project: &str) -> Caller {
        Caller {
            principal,
            project: project.into(),
        }
    }

    fn owner(project: &str) -> Caller {
        caller(
            Principal::Owner {
                identity: "test".into(),
            },
            project,
        )
    }

    fn session(kind: CallerKind, mode: SessionMode) -> OpContext {
        OpContext::new(Session {
            caller: SessionCaller {
                kind,
                agent_id: None,
                pid: None,
            },
            mode,
        })
    }

    fn authority<'a>(
        caller: &'a Caller,
        session: &'a OpContext,
        lease: Option<LeaseState<'a>>,
    ) -> Authority<'a> {
        Authority {
            project: "p",
            caller,
            session: Some(session),
            lease,
        }
    }

    /// Each reading is 25 ms after the one before it, so a tick, which reads
    /// twice, lasts exactly 25 ms.
    #[derive(Default)]
    struct Stepping(AtomicU64);

    impl MonotonicClock for Stepping {
        fn now(&self) -> Duration {
            Duration::from_millis(self.0.fetch_add(25, Ordering::SeqCst))
        }
    }

    fn task(id: &str, status: TaskStatus) -> Task {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "title": id,
            "description": "",
            "status": status,
            "priority": 3,
            "labels": [],
            "depends_on": [],
            "created_at": "2025-01-01T00:00:00.000Z",
            "updated_at": "2025-01-01T00:00:00.000Z",
            "attempts": 0,
            "max_attempts": 3,
        }))
        .unwrap()
    }

    async fn owner_reads_absence_then_the_sample(storage: &dyn Storage) {
        use TaskStatus::{Done, InProgress, Retrying, Review, Todo};

        let me = owner("p");
        storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                for (id, status) in [
                    ("tsk_1", Todo),
                    ("tsk_2", Todo),
                    ("tsk_3", Todo),
                    ("tsk_4", InProgress),
                    ("tsk_5", Review),
                    ("tsk_6", Review),
                    ("tsk_7", Done),
                ] {
                    unit.create(Entity::Task(Box::new(task(id, status))))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let ask = authority(&me, &cli, None);
        let mut measured = MeasuredTick::new(LegacyScheduler, Stepping::default());

        assert_eq!(read_last_tick(&ask, || measured.last()).unwrap(), None);

        let snapshot = storage.read(me.clone()).await.unwrap();
        measured
            .tick_snapshot(snapshot.as_ref(), 0, TickSettings::default())
            .await
            .unwrap();

        let sample = read_last_tick(&ask, || measured.last())
            .unwrap()
            .expect("the recorded tick");
        assert_eq!(sample.duration, Duration::from_millis(25));
        assert_eq!(
            sample.open_tasks.iter().collect::<Vec<_>>(),
            [(Todo, 3), (InProgress, 1), (Retrying, 0), (Review, 2)]
        );
    }

    #[tokio::test]
    async fn owner_reads_absence_then_the_sample_on_files() {
        let root = tempfile::tempdir().unwrap();
        owner_reads_absence_then_the_sample(&FileStorage::new(root.path())).await;
    }

    #[tokio::test]
    async fn owner_reads_absence_then_the_sample_on_sqlite() {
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
        owner_reads_absence_then_the_sample(&storage).await;
        storage.close().await.unwrap();
    }

    #[test]
    fn a_refused_caller_causes_no_read() {
        let current = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lin".into(),
            epoch: 2,
            expires_at: 0,
        };
        let held = LeaseState {
            current: &current,
            lineage: "lin",
            epoch: 2,
            held_by_caller: true,
        };
        let worker = caller(
            Principal::Worker {
                identity: "w".into(),
            },
            "p",
        );
        let task = caller(
            Principal::Task {
                identity: "t".into(),
                task: "tsk_1".into(),
                run: "run_1".into(),
                lineage: "lin".into(),
                epoch: 2,
            },
            "p",
        );
        let (mine, elsewhere) = (owner("p"), owner("q"));
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let mcp = session(CallerKind::Mcp, SessionMode::Normal);
        let agent = session(CallerKind::Agent, SessionMode::Normal);

        let mut recorder = TickRecorder::new(Stepping::default());
        recorder.decide(
            &LegacyScheduler,
            &orch_core::scheduler::SchedulerView {
                request: orch_core::scheduler::Request::Tick,
                now_ms: 0,
                tasks: Vec::new(),
                agents: Vec::new(),
                leases: Vec::new(),
                retries: Vec::new(),
                paused_goals: Default::default(),
                controller: None,
                max_local_runs: 1,
            },
        );
        let reads = Cell::new(0);

        for (what, caller, session, lease) in [
            ("a worker holding a lease", &worker, &cli, Some(held)),
            ("a task holding its lease", &task, &cli, Some(held)),
            ("the owner of another project", &elsewhere, &cli, None),
            ("an MCP session", &mine, &mcp, None),
            ("agent context", &mine, &agent, None),
        ] {
            let error = read_last_tick(&authority(caller, session, lease), || {
                reads.set(reads.get() + 1);
                recorder.last()
            })
            .expect_err(what);
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::NotPermitted, Execution::NotExecuted),
                "{what}"
            );
            assert_eq!(reads.get(), 0, "{what}");
        }

        // The same witness counts the read of an admitted caller, here a
        // read-only one: this is a read.
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        let sample = read_last_tick(&authority(&mine, &read_only, None), || {
            reads.set(reads.get() + 1);
            recorder.last()
        })
        .unwrap();
        assert!(sample.is_some());
        assert_eq!(reads.get(), 1);
    }
}
