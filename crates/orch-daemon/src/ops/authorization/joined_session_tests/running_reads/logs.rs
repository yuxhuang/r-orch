use std::{future::pending, path::Path};

use orch_domain::{OrchestratorEvent, Run, RunStatus};
use orch_engine::{
    NativeRuntime,
    events::{EventBus, EventSubscription},
};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::{
    frame::{MAX_FRAME_BYTES, Part, PartFrame, PartKind, WRITE_TIMEOUT},
    ndjson,
    ops::Request,
};
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::ops::authorization::joined_reads::logs::{LookupRun, admit, run};

const RUN: &str = "run_logs";
const FOREIGN: &str = "synthetic-other";
const FILE_RUN: &str = "run_file_only";
const DECOY: &[u8] = b"{\"data\":\"file-only event\"}\n";

struct LogsFixture {
    root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
}

fn finished_run(id: &str, task: &str, agent: &str) -> Run {
    Run {
        id: id.into(),
        task_id: task.into(),
        agent_id: agent.into(),
        attempt: 1,
        status: RunStatus::Succeeded,
        started_at: iso_from_epoch_ms(NOW - 1000),
        finished_at: Some(iso_from_epoch_ms(NOW)),
        workspace_path: String::new(),
        prompt: String::new(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

impl LogsFixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().expect("a new temporary project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");
        let storage = open_storage(&data);
        for (project, task, agent) in [
            (served.key.as_str(), "tsk_local", "agt_local"),
            (FOREIGN, "tsk_foreign", "agt_foreign"),
        ] {
            storage
                .transaction(owner(project), Lane::Entities, move |unit| {
                    unit.create(Entity::Run(Box::new(finished_run(RUN, task, agent))))
                })
                .await
                .expect("seed a finished run");
        }
        storage.close().await.expect("release the seeding database");
        let path = decoy(root.path());
        std::fs::create_dir_all(path.parent().expect("the decoy has a parent"))
            .expect("create the decoy directory");
        std::fs::write(path, DECOY).expect("write the invented event decoy");
        let legacy_run = Paths::new(root.path())
            .run_path(FILE_RUN)
            .expect("a valid legacy run path");
        let legacy = serde_json::to_vec(&finished_run(FILE_RUN, "tsk_local", "agt_local"))
            .expect("encode a synthetic run record");
        std::fs::write(legacy_run, legacy).expect("write the legacy run record");
        Self { root, data, served }
    }

    async fn start(&self) -> NativeRuntime {
        start(self.root.path(), &self.data, &self.served).await
    }

    async fn assert_untouched(&self) {
        assert_eq!(
            std::fs::read(decoy(self.root.path())).expect("read the decoy"),
            DECOY
        );
        let project = self.served.key.as_str();
        let (tasks, runs, leases, saved) = work_state(&self.data, &owner(project)).await;
        assert_eq!(
            (tasks, runs, leases, saved),
            (vec![(SEEDED_TASK.into(), 1)], 1, 0, Some(false))
        );
        let (tasks, runs, leases, _) = work_state(&self.data, &owner(FOREIGN)).await;
        assert_eq!((tasks, runs, leases), (vec![], 1, 0));
        let directory = DataDir::acquire(&self.data, &holder()).expect("retake the directory");
        let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the reopened SQLite database");
        for (key, task, agent) in [
            (project, "tsk_local", "agt_local"),
            (FOREIGN, "tsk_foreign", "agt_foreign"),
        ] {
            let count: i64 = db
                .query_row(
                    "SELECT count(*) FROM intents WHERE project_id = ?1",
                    [key],
                    |row| row.get(0),
                )
                .expect("count all intents, including completed ones");
            assert_eq!(count, 0);
            let actual: (i64, String, String) = db.query_row(
                "SELECT revision, task_id, agent_id FROM runs WHERE project_id = ?1 AND id = ?2",
                [key, RUN],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ).expect("read the seeded run after reopening");
            assert_eq!(actual, (1, task.into(), agent.into()));
        }
    }

    async fn stop(self, runtime: NativeRuntime) {
        stop_and_reopen(runtime, &self.data).await;
        self.assert_untouched().await;
    }
}

fn decoy(root: &Path) -> PathBuf {
    Paths::new(root)
        .run_events_path(FILE_RUN)
        .expect("a valid decoy run path")
}

fn follow(args: Value) -> Request {
    frame("logs.follow", args).req
}

fn channel() -> (OpContext, mpsc::Receiver<Part>) {
    let (tx, rx) = mpsc::channel(16);
    let ctx = cli().for_request(
        frame("logs.follow", json!({})).id,
        orch_proto::ops::OpClass::Read,
        Some(tx),
    );
    (ctx, rx)
}

fn retry(run: &str, attempt: u32) -> OrchestratorEvent {
    OrchestratorEvent::RunRetry {
        run_id: run.into(),
        attempt,
        delay_ms: 0,
    }
}

async fn unexpected_lookup(
    _: Caller,
    _: LookupRun,
) -> Result<Result<Option<(String, String)>, orch_core::store::StoreError>, NativeReadError> {
    panic!("this case requires no run lookup")
}

#[test]
fn joined_logs_follow_only_live_events_and_filters_within_the_served_project() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let project = fixture.served.key.as_str();
        let served = served_facts(project, None, NOW);

        for (args, expected, lookups) in [
            (json!({}), vec![1, 2, 3], 0),
            (json!({"run_id": RUN}), vec![1], 0),
            (json!({"task_id": "tsk_local"}), vec![1], 3),
            (json!({"agent_id": "agt_local"}), vec![1], 3),
            (json!({"task_id": "tsk_foreign"}), vec![], 3),
        ] {
            let (ctx, mut rx) = channel();
            let auth = record(&ctx, owner(project), None);
            let bus = EventBus::new();
            let request = follow(args);
            bus.emit(retry(RUN, 99));
            let stream = admit(
                &served,
                &ctx,
                Some(&auth),
                &request,
                |_| Ok(bus.subscribe()),
            )
            .expect("owner is admitted");
            for (run, attempt) in [(RUN, 1), (FILE_RUN, 2), ("run_unknown", 3)] {
                bus.emit(retry(run, attempt));
            }
            drop(bus);
            let asked = Cell::new(0);
            run(
                stream,
                EventSubscription::recv,
                |caller, work| {
                    asked.set(asked.get() + 1);
                    runtime.read(caller, work)
                },
                || (None, Some(&auth), NOW),
                pending(),
            )
            .await
            .expect("the closed bus ends successfully");
            assert_eq!(asked.get(), lookups);
            for (n, attempt) in expected.into_iter().enumerate() {
                let part = rx.try_recv().expect("one live matching part");
                assert_eq!(part.kind, PartKind::Event);
                assert_eq!(part.n, n as u64);
                let value: Value =
                    serde_json::from_str(part.data.get()).expect("event payload is JSON");
                assert_eq!(value["attempt"], attempt);
            }
            assert!(rx.try_recv().is_err(), "no old or additional event");
        }

        fixture.stop(runtime).await;
    });
}

// The event names its own task and agent and no run, so no lookup can fill them.
#[test]
fn joined_logs_match_a_claimed_team_task_by_its_task_and_agent() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let served = served_facts(&fixture.served.key, None, NOW);

        for (args, matched) in [
            (json!({"agent_id": "agt_local"}), true),
            (json!({"agent_id": "agt_other"}), false),
            (
                json!({"task_id": "tsk_local", "agent_id": "agt_local"}),
                true,
            ),
            (
                json!({"task_id": "tsk_local", "agent_id": "agt_other"}),
                false,
            ),
        ] {
            let (ctx, mut rx) = channel();
            let auth = record(&ctx, owner(served.project), None);
            let bus = EventBus::new();
            let request = follow(args);
            let stream = admit(
                &served,
                &ctx,
                Some(&auth),
                &request,
                |_| Ok(bus.subscribe()),
            )
            .expect("owner is admitted");
            bus.emit(OrchestratorEvent::TeamTaskClaimed {
                team_id: "team_local".into(),
                task_id: "tsk_local".into(),
                agent_id: "agt_local".into(),
            });
            drop(bus);
            run(
                stream,
                EventSubscription::recv,
                unexpected_lookup,
                || (None, Some(&auth), NOW),
                pending(),
            )
            .await
            .expect("the closed bus ends successfully");
            assert_eq!(rx.try_recv().is_ok(), matched, "{request:?}");
            assert!(rx.try_recv().is_err(), "at most one part");
        }

        fixture.stop(runtime).await;
    });
}

#[test]
fn joined_logs_refuse_worker_mcp_and_other_project_before_subscription() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let project = fixture.served.key.as_str();
        let served = served_facts(project, None, NOW);
        let mut worker = worker();
        worker.project = project.into();
        let bus = EventBus::new();
        let request = follow(json!({}));
        let asked = Cell::new(0);
        for (ctx, caller) in [
            (cli(), worker),
            (
                session(CallerKind::Mcp, SessionMode::Normal),
                owner(project),
            ),
            (cli(), owner(FOREIGN)),
        ] {
            let auth = record(&ctx, caller, None);
            let result = admit(&served, &ctx, Some(&auth), &request, |_| {
                asked.set(asked.get() + 1);
                Ok(bus.subscribe())
            });
            let error = result.err().expect("the observation must be refused");
            assert_eq!(
                (error.code, error.execution),
                (ErrorCode::NotPermitted, Execution::NotExecuted)
            );
        }
        assert_eq!(asked.get(), 0);
        assert_eq!(bus.subscriber_count(), 0);
        fixture.stop(runtime).await;
    });
}

#[test]
fn joined_logs_recheck_the_lease_after_waiting_for_part_capacity() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let project = fixture.served.key.as_str();
        let held = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW,
        };
        let newer = Lease {
            epoch: 2,
            ..held.clone()
        };
        let mut caller = task();
        caller.project = project.into();
        let (ctx, mut rx) = channel();
        let auth = record(&ctx, caller, Some(held.clone()));
        let bus = EventBus::new();
        let request = follow(json!({}));
        let stream = admit(
            &served_facts(project, Some(&held), NOW),
            &ctx,
            Some(&auth),
            &request,
            |_| Ok(bus.subscribe()),
        )
        .expect("the task is admitted at its deadline");
        bus.emit(retry(RUN, 1));
        let current = Cell::new(&held);
        let (reading_second, second_started) = oneshot::channel();
        let mut reading_second = Some(reading_second);
        let result = run(
            stream,
            async |events| {
                let event = events.recv().await;
                if matches!(
                    event.as_deref(),
                    Some(OrchestratorEvent::RunRetry { attempt: 2, .. })
                ) {
                    reading_second
                        .take()
                        .expect("the second event arrives once")
                        .send(())
                        .expect("the test waits for the parked event");
                }
                event
            },
            unexpected_lookup,
            || (Some(current.get().clone()), Some(&auth), NOW),
            pending(),
        );
        let (result, ()) = tokio::join!(result, async {
            let first = rx.recv().await.expect("the first event is admitted");
            assert_eq!(first.n, 0);
            // Park the next event behind a full part channel, then change the
            // epoch before the channel can accept it.
            let tx = ctx.parts.as_ref().expect("the request has a part channel");
            for _ in 0..16 {
                tx.try_send(first.clone()).expect("fill the channel");
            }
            bus.emit(retry(RUN, 2));
            second_started
                .await
                .expect("the second event reached the full channel");
            current.set(&newer);
            assert_eq!(rx.try_recv().expect("free one slot").n, 0);
        });
        let error = result.expect_err("the revoked follower is refused");
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::NotPermitted, Execution::NotExecuted)
        );
        for _ in 0..15 {
            assert_eq!(rx.try_recv().expect("only the fill parts remain").n, 0);
        }
        assert!(rx.try_recv().is_err());
        fixture.stop(runtime).await;
    });
}

#[test]
fn joined_logs_request_cancel_and_disconnect_end_the_observation() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let project = fixture.served.key.as_str();
        let served = served_facts(project, None, NOW);
        let request = follow(json!({}));

        for disconnect in [false, true] {
            let (ctx, rx) = channel();
            let auth = record(&ctx, owner(project), None);
            let stream = admit(&served, &ctx, Some(&auth), &request, |caller| {
                runtime.follow_events(caller)
            })
            .expect("admit an idle subscription");
            let result = run(
                stream,
                async |events| events.next().await,
                unexpected_lookup,
                || (None, Some(&auth), NOW),
                pending(),
            );
            let (result, ()) = tokio::join!(result, async {
                if disconnect {
                    drop(rx);
                } else {
                    ctx.cancel_observation();
                }
            });
            assert_eq!(
                json!(result.expect("the observation ends normally")),
                Value::Null
            );
        }
        fixture.stop(runtime).await;
    });
}

#[test]
fn joined_logs_stop_releases_an_idle_follower_and_the_directory() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let served = served_facts(&fixture.served.key, None, NOW);
        let (ctx, _rx) = channel();
        let request = follow(json!({}));
        let auth = record(&ctx, owner(served.project), None);
        let stream = admit(&served, &ctx, Some(&auth), &request, |caller| {
            runtime.follow_events(caller)
        })
        .expect("admit an idle subscription");
        let observing = run(
            stream,
            async |events| events.next().await,
            unexpected_lookup,
            || (None, Some(&auth), NOW),
            pending(),
        );
        let (observed, ()) = tokio::join!(observing, stop_and_reopen(runtime, &fixture.data));
        observed.expect("the idle follower ends on the seal");
        fixture.assert_untouched().await;
    });
}

#[test]
fn joined_logs_stop_releases_the_directory_while_a_follower_never_reads() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let served = served_facts(&fixture.served.key, None, NOW);
        let (ctx, rx) = channel();
        let request = follow(json!({}));
        let auth = record(&ctx, owner(served.project), None);
        let bus = EventBus::new();
        let (blocked, at_capacity) = oneshot::channel();
        let (stopped, stopping) = oneshot::channel();
        let mut blocked = Some(blocked);
        let stream = admit(&served, &ctx, Some(&auth), &request, |caller| {
            Ok((runtime.follow_events(caller)?, bus.subscribe()))
        })
        .expect("admit a subscription with an invented event source");
        for attempt in 0..17 {
            bus.emit(retry(RUN, attempt));
        }

        let observing = run(
            stream,
            async |(_, events)| {
                let event = events.recv().await;
                if ctx.parts.as_ref().is_some_and(|tx| tx.capacity() == 0) {
                    blocked
                        .take()
                        .expect("reached the last event")
                        .send(())
                        .expect("stop waits for backpressure");
                }
                event
            },
            unexpected_lookup,
            || (None, Some(&auth), NOW),
            async { stopping.await.expect("Stop signals the observer") },
        );
        let (observed, ()) = tokio::join!(observing, async {
            at_capacity
                .await
                .expect("the follower reached the full channel");
            assert_eq!(rx.len(), 16);
            // The bounded channel is never drained, including through lock
            // reacquisition. Only then deliver the transport's Stop signal.
            stop_and_reopen(runtime, &fixture.data).await;
            stopped
                .send(())
                .expect("the follower is still waiting for output");
        });
        observed.expect("Stop cancels the blocked observer");
        assert!(
            !ctx.is_cancelled(),
            "the observer did not use the send timeout"
        );
        assert_eq!(rx.len(), 16);
        fixture.assert_untouched().await;
    });
}

#[test]
fn joined_logs_preserve_part_numbers_for_events_that_the_frame_bound_drops() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let served = served_facts(&fixture.served.key, None, NOW);
        let (ctx, mut rx) = channel();
        let request = follow(json!({}));
        let auth = record(&ctx, owner(served.project), None);
        let bus = EventBus::new();
        let stream = admit(
            &served,
            &ctx,
            Some(&auth),
            &request,
            |_| Ok(bus.subscribe()),
        )
        .expect("owner is admitted");
        bus.emit(OrchestratorEvent::AgentOutput {
            run_id: RUN.into(),
            agent_id: "agt_local".into(),
            data: "x".repeat(MAX_FRAME_BYTES),
        });
        bus.emit(retry(RUN, 2));
        drop(bus);
        run(
            stream,
            EventSubscription::recv,
            unexpected_lookup,
            || (None, Some(&auth), NOW),
            pending(),
        )
        .await
        .expect("an oversized event does not end the stream");
        let id = ctx.request_id.expect("the observation has a request ID");
        let first = PartFrame {
            id,
            part: rx.try_recv().expect("the oversized part keeps its number"),
        };
        assert_eq!(first.part.n, 0);
        assert!(matches!(
            ndjson::encode(&first, MAX_FRAME_BYTES),
            Err(ndjson::CodecError::Oversize { .. })
        ));
        let second = PartFrame {
            id,
            part: rx.try_recv().expect("the next part is present"),
        };
        assert_eq!(second.part.n, 1);
        assert!(ndjson::encode(&second, MAX_FRAME_BYTES).is_ok());
        fixture.stop(runtime).await;
    });
}

#[test]
fn joined_logs_cancel_when_a_part_cannot_be_sent_within_the_transport_timeout() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let served = served_facts(&fixture.served.key, None, NOW);
        let (ctx, rx) = channel();
        let request = follow(json!({}));
        let auth = record(&ctx, owner(served.project), None);
        let bus = EventBus::new();
        let stream = admit(
            &served,
            &ctx,
            Some(&auth),
            &request,
            |_| Ok(bus.subscribe()),
        )
        .expect("owner is admitted");
        for attempt in 0..17 {
            bus.emit(retry(RUN, attempt));
        }
        tokio::time::pause();
        let start = tokio::time::Instant::now();
        run(
            stream,
            EventSubscription::recv,
            unexpected_lookup,
            || (None, Some(&auth), NOW),
            pending(),
        )
        .await
        .expect("part timeout ends the observation normally");
        assert!(start.elapsed() >= WRITE_TIMEOUT);
        tokio::time::resume();
        assert!(ctx.is_cancelled());
        assert_eq!(rx.len(), 16);
        fixture.stop(runtime).await;
    });
}

#[test]
fn joined_logs_end_without_a_part_when_the_run_lookup_fails() {
    within(|| async {
        let fixture = LogsFixture::new().await;
        let runtime = fixture.start().await;
        let served = served_facts(&fixture.served.key, None, NOW);
        let (ctx, mut rx) = channel();
        let request = follow(json!({"task_id": "tsk_local"}));
        let auth = record(&ctx, owner(served.project), None);
        let bus = EventBus::new();

        for sealed in [false, true] {
            let stream = admit(
                &served,
                &ctx,
                Some(&auth),
                &request,
                |_| Ok(bus.subscribe()),
            )
            .expect("owner is admitted");
            bus.emit(retry(RUN, 1));
            let result = run(
                stream,
                EventSubscription::recv,
                async |_, _| {
                    if sealed {
                        Err(NativeReadError::Stopping)
                    } else {
                        Ok(Err(orch_core::store::StoreError::Unrepresentable))
                    }
                },
                || (None, Some(&auth), NOW),
                pending(),
            )
            .await;
            if sealed {
                result.expect("a sealed lookup ends the observation normally");
            } else {
                let error = result.expect_err("the failed lookup ends the observation");
                assert_eq!(error.execution, Execution::NotExecuted);
            }
            assert!(
                rx.try_recv().is_err(),
                "no part following the lookup failure"
            );
        }
        fixture.stop(runtime).await;
    });
}
