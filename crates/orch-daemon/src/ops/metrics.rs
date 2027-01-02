//! The owner's read of the last scheduler tick (R57) and of the writer's and its
//! log's figures (R126), **inactive**: `metrics.get`
//! is not registered, no connection reaches this and nothing in the daemon runs a
//! recorded tick yet. The inactive session entry and the inactive joined read
//! each compose the protocol 3 reply.
//!
//! It adds no rule of its own. [`authorize`] decides under
//! [`DaemonOperation::ReadMetrics`] (R52 to R54), and only an admitted call reads
//! the recorder or storage.

use orch_domain::TaskStatus;
use orch_engine::scheduler::metrics::TickSample;
use orch_infra::sqlite::WalFigures;
use orch_proto::error::ErrorBody;
use orch_proto::v3::metrics_get::{
    self, CommitSeconds, MetricsGetFrame, MetricsGetResult, OpenTasks, TickSeconds,
};
use orch_proto::v3::response::OkFrame3;

use super::authorization::{Authority, DaemonOperation, Subject, authorize};
use super::read_reply::ReadReply;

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

/// The protocol 3 reply to `metrics.get`: the sample [`read_last_tick`] admits
/// and the figures `figures` then reads, in the wire's units and members, with
/// `null` for each value there is none of. A few numbers, so it is always one
/// frame. A refused caller causes neither read.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "inactive until metrics.get is registered")
)]
pub(super) fn reply_last_tick<'a>(
    authority: &Authority<'_>,
    request: &MetricsGetFrame,
    observed_commit_seq: u64,
    last: impl FnOnce() -> Option<&'a TickSample>,
    figures: impl FnOnce() -> Result<WalFigures, ErrorBody>,
) -> Result<ReadReply, ErrorBody> {
    let sample = read_last_tick(authority, last)?;
    metrics_reply(request, observed_commit_seq, sample, figures()?)
}

/// The reply that carries `sample` and `figures`. It decides nothing: the caller
/// has admitted the read.
pub(super) fn metrics_reply(
    request: &MetricsGetFrame,
    observed_commit_seq: u64,
    sample: Option<&TickSample>,
    figures: WalFigures,
) -> Result<ReadReply, ErrorBody> {
    let last_tick = sample.map(|sample| {
        let count = |status| sample.open_tasks.get(status);
        metrics_get::TickSample {
            scheduler_tick_seconds: TickSeconds::try_from(sample.duration.as_secs_f64())
                .expect("a duration is finite and not negative"),
            scheduler_open_tasks: OpenTasks {
                todo: count(TaskStatus::Todo),
                in_progress: count(TaskStatus::InProgress),
                retrying: count(TaskStatus::Retrying),
                review: count(TaskStatus::Review),
            },
        }
    });
    let writer_commit_seconds = figures.writer_commit.map(|time| {
        CommitSeconds::try_from(time.as_secs_f64()).expect("a duration is finite and not negative")
    });
    let body = serde_json::value::to_raw_value(&MetricsGetResult {
        last_tick,
        writer_commit_seconds,
        wal_bytes: figures.wal_bytes,
        wal_file_bytes: figures.wal_file_bytes,
    })
    .expect("a metrics result is JSON");
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || "metrics".to_owned(),
    )
}

#[cfg(test)]
#[path = "../../../orch-engine/tests/file_ticks/mod.rs"]
#[expect(
    unreachable_pub,
    reason = "the file is shared with the orch-engine tests"
)]
mod file_ticks;

#[cfg(test)]
mod tests {
    use super::file_ticks::FileTicks;
    use std::cell::Cell;
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use orch_core::scheduler::SchedTask;
    use orch_core::store::leases::Lease;
    use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
    use orch_domain::{Task, TaskStatus};
    use orch_engine::scheduler::LegacyScheduler;
    use orch_engine::scheduler::metrics::{
        MonotonicClock, OpenTasks as EngineOpenTasks, TickRecorder,
    };
    use orch_engine::scheduler::stored::{MeasuredTick, TickSettings, TickStore};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::error::{ErrorCode, Execution};
    use orch_proto::frame::RequestId;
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

    fn request(id: u64) -> MetricsGetFrame {
        let line = format!(r#"{{"id":{id},"req":{{"op":"metrics.get","args":{{}}}}}}"#);
        MetricsGetFrame::decode(line.as_bytes()).unwrap()
    }

    /// The reply's line: this result never needs parts.
    fn only_line(reply: ReadReply) -> String {
        let mut lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1, "one frame");
        String::from_utf8(lines.remove(0)).unwrap()
    }

    fn no_figures() -> Result<WalFigures, ErrorBody> {
        Ok(WalFigures::default())
    }

    const NO_FIGURES: &str =
        r#""writer_commit_seconds":null,"wal_bytes":null,"wal_file_bytes":null"#;

    async fn owner_reads_absence_then_the_sample(storage: &dyn TickStore) {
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
        let absent = reply_last_tick(&ask, &request(7), 42, || measured.last(), no_figures)
            .expect("reply before the first tick");
        assert_eq!(
            only_line(absent),
            format!(r#"{{"id":7,"ok":{{"last_tick":null,{NO_FIGURES}}},"commit_seq":42}}"#) + "\n"
        );

        let snapshot = storage.tick_snapshot(me.clone()).await.unwrap();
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
        let figures = WalFigures {
            writer_commit: Some(Duration::from_millis(7)),
            wal_bytes: Some(0),
            wal_file_bytes: Some(u64::MAX),
        };
        let populated = reply_last_tick(&ask, &request(7), 43, || measured.last(), || Ok(figures))
            .expect("reply with a tick and WAL figures");
        assert_eq!(
            only_line(populated),
            concat!(
                r#"{"id":7,"ok":{"last_tick":{"scheduler_tick_seconds":0.025,"#,
                r#""scheduler_open_tasks":{"todo":3,"in_progress":1,"retrying":0,"review":2}},"#,
                r#""writer_commit_seconds":0.007,"wal_bytes":0,"#,
                r#""wal_file_bytes":18446744073709551615},"#,
                r#""commit_seq":43}"#,
                "\n"
            )
        );
    }

    /// The longest request id and commit ordinal around the shortest, the
    /// finest and the longest duration, with a task of every status.
    #[test]
    fn a_reply_is_one_exact_frame_at_the_extreme_widths() {
        let me = owner("p");
        let cli = session(CallerKind::Cli, SessionMode::Normal);
        let every: Vec<SchedTask> = TaskStatus::ALL
            .into_iter()
            .zip(0..)
            .map(|(status, ordinal)| SchedTask {
                ordinal,
                task: task(status.as_str(), status),
            })
            .collect();
        // An open status the wire has no member for would be dropped.
        assert_eq!(EngineOpenTasks::count(&every).total(), 4);

        for (duration, seconds) in [
            (Duration::ZERO, "0.0"),
            (Duration::from_nanos(1), "1e-9"),
            (Duration::MAX, "1.8446744073709552e+19"),
        ] {
            let sample = TickSample {
                duration,
                open_tasks: EngineOpenTasks::count(&every),
            };
            let reply = reply_last_tick(
                &authority(&me, &cli, None),
                &request(u64::MAX),
                u64::MAX,
                || Some(&sample),
                no_figures,
            )
            .unwrap();
            let expected = format!(
                concat!(
                    r#"{{"id":{max},"ok":{{"last_tick":{{"scheduler_tick_seconds":{seconds},"#,
                    r#""scheduler_open_tasks":{{"todo":1,"in_progress":1,"retrying":1,"review":1}}}},"#,
                    r#"{figures}}},"#,
                    r#""commit_seq":{max}}}"#,
                    "\n"
                ),
                max = u64::MAX,
                seconds = seconds,
                figures = NO_FIGURES,
            );
            assert_eq!(only_line(reply), expected);
        }
    }

    /// The largest line this reply can be is 401 bytes with its LF: counts the
    /// engine cannot be made to hold here, and the longest number the codec
    /// admits.
    #[test]
    fn the_widest_result_the_codec_admits_is_one_frame() {
        let widest = MetricsGetResult {
            last_tick: Some(metrics_get::TickSample {
                scheduler_tick_seconds: TickSeconds::try_from(f64::MIN_POSITIVE).unwrap(),
                scheduler_open_tasks: OpenTasks {
                    todo: u64::MAX,
                    in_progress: u64::MAX,
                    retrying: u64::MAX,
                    review: u64::MAX,
                },
            }),
            writer_commit_seconds: Some(
                CommitSeconds::try_from(f64::MIN_POSITIVE).expect("a finite positive duration"),
            ),
            wal_bytes: Some(u64::MAX),
            wal_file_bytes: Some(u64::MAX),
        };
        let body = serde_json::value::to_raw_value(&widest).unwrap();
        assert_eq!(body.get().len(), 333);
        let frame = OkFrame3::applied(RequestId(NonZeroU64::MAX), body, u64::MAX);
        let reply = ReadReply::new(frame, || "metrics".to_owned()).unwrap();
        assert_eq!(only_line(reply).len(), 401);
    }

    #[tokio::test]
    async fn owner_reads_absence_then_the_sample_on_files() {
        let root = tempfile::tempdir().unwrap();
        owner_reads_absence_then_the_sample(&FileTicks::new(root.path())).await;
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

            let error = reply_last_tick(
                &authority(caller, session, lease),
                &request(7),
                0,
                || {
                    reads.set(reads.get() + 1);
                    recorder.last()
                },
                || {
                    reads.set(reads.get() + 1);
                    no_figures()
                },
            )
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
        reply_last_tick(
            &authority(&mine, &read_only, None),
            &request(7),
            0,
            || {
                reads.set(reads.get() + 1);
                recorder.last()
            },
            || {
                reads.set(reads.get() + 1);
                no_figures()
            },
        )
        .unwrap();
        assert_eq!(reads.get(), 3);
    }
}
