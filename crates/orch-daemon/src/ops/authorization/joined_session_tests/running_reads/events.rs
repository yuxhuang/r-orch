//! Hosted proofs for the inactive joined event reads. All state is invented.

use super::registry::standalone_failure;
use super::{
    AdmittedRead, COMMIT, NOW, ServedProject, answer, assert_refused, cli, fixture, frame, holder,
    open_storage, owner, record, result, served_facts, session, start, stop_and_reopen, task,
    within, worker,
};
use crate::ops::OpContext;
use crate::ops::authorization::joined_session_tests::running_changes::registry::legacy_handler;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::protocol3::read_error;
use crate::ops::read_reply::ReadReply;
use crate::session::MAX_STREAMED_RESULT_BYTES;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::{
    Caller, Lane, StorageExt, StoreError, events::SequencedEvent, leases::Lease,
};
use orch_domain::{RunEvent, RunEventType};
use orch_engine::NativeReadError;
use orch_engine::container::NativeRuntime;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, limits::MAX_CHUNK_BYTES};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::{key::RequestKey, request::RequestFrame3};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::path::PathBuf;
use std::time::Duration;

const RUN: &str = "run_a";
const ABSENT: &str = "run_missing";

struct EventFixture {
    root: tempfile::TempDir,
    _other_root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
    foreign: ServedProject,
}

fn project() -> (tempfile::TempDir, ServedProject) {
    let root = tempfile::tempdir().expect("a new invented project root");
    std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
    let served = ServedProject::from_root(root.path());
    (root, served)
}

impl EventFixture {
    async fn new(rows: &[SequencedEvent]) -> Self {
        let (root, served) = project();
        let (other_root, foreign) = project();
        assert_ne!(served.key, foreign.key);
        let data = root.path().join("data");
        let storage = open_storage(&data);
        storage.close().await.expect("close the fixture database");
        drop(storage);
        let fixture = Self {
            root,
            _other_root: other_root,
            data,
            served,
            foreign,
        };
        fixture.seed(&fixture.served.key, rows).await;
        fixture
            .seed(&fixture.foreign.key, &[event(1, json!("foreign event"))])
            .await;
        for run in [RUN, ABSENT] {
            let path = Paths::new(fixture.root.path())
                .run_events_path(run)
                .expect("an invented JSONL path");
            std::fs::create_dir_all(path.parent().expect("the run directory"))
                .expect("create the fixture's legacy run directory");
            std::fs::write(path, decoy()).expect("write the invented legacy event");
        }
        fixture
    }

    async fn seed(&self, project: &str, rows: &[SequencedEvent]) {
        // Use a temporary offline fence for the append API. It is gone
        // before startup and no work is given out to create it.
        let lineage: String = {
            let dir = DataDir::acquire(&self.data, &holder()).expect("the fixture is offline");
            let db = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open the offline fixture writer");
            let lineage: String = db
                .query_row(
                    "SELECT value FROM daemon_config WHERE key = 'lineage'",
                    [],
                    |row| row.get(0),
                )
                .expect("the database has its lineage");
            assert_eq!(
                db.execute(
                    "INSERT INTO leases (project_id, task_id, run_id, agent_id, worker_id,
                                         epoch, lineage, state, granted_at, renewed_at, expires_at)
                     VALUES (?1, 'tsk_seed', ?2, 'agt_seed', 'local_worker',
                             1, ?3, 'active', ?4, ?4, ?5)",
                    (project, RUN, &lineage, NOW, NOW + 1_000),
                )
                .expect("write the temporary fence through storage"),
                1
            );
            lineage
        };
        let storage = open_storage(&self.data);
        let rows = rows.to_vec();
        storage
            .transaction(owner(project), Lane::Events, move |unit| {
                unit.append_events(RUN, &lineage, 1, &rows)?;
                unit.release_lease("tsk_seed", &lineage, 1)?;
                Ok(())
            })
            .await
            .expect("append the fixture events and release the fence");
        storage.close().await.expect("close the event seeder");
    }

    async fn start(&self) -> NativeRuntime {
        start(self.root.path(), &self.data, &self.served).await
    }

    fn assert_reopened(&self) {
        let dir = DataDir::acquire(&self.data, &holder()).expect("Stop frees the directory");
        let db = open_connection(&dir, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open a fresh offline reader");
        for project in [&self.served.key, &self.foreign.key] {
            let counts: (i64, i64, i64) = db
                .query_row(
                    "SELECT (SELECT count(*) FROM runs WHERE project_id = ?1),
                            (SELECT count(*) FROM leases WHERE project_id = ?1),
                            (SELECT count(*) FROM intents WHERE project_id = ?1)",
                    [project],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .expect("read all runs, leases and intents including completed ones");
            assert_eq!(counts, (0, 0, 0), "{project} has unexpected work");
        }
        for run in [RUN, ABSENT] {
            let path = Paths::new(self.root.path())
                .run_events_path(run)
                .expect("legacy path");
            assert_eq!(std::fs::read(path).expect("the decoy remains"), decoy());
        }
    }

    async fn finish(&self, runtime: NativeRuntime) {
        stop_and_reopen(runtime, &self.data).await;
        self.assert_reopened();
    }
}

fn event(seq: u64, data: Value) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: format!("2026-01-01T00:00:{:02}Z", 59 - seq),
            event_type: RunEventType::AgentOutput,
            data,
        },
    }
}

fn decoy() -> Vec<u8> {
    let mut bytes = serde_json::to_vec(&event(1, json!("legacy decoy")).event)
        .expect("the legacy event serializes");
    bytes.push(b'\n');
    bytes
}

fn request(run: &str, count: Option<u32>) -> RequestFrame3 {
    let mut request = match count {
        None => frame("run.events", json!({"run_id": run})),
        Some(count) => frame("run.events_tail", json!({"run_id": run, "count": count})),
    };
    request.key = Some(RequestKey::new("invented-read-key").expect("a valid ignored read key"));
    request
}

fn task_lease() -> Lease {
    Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    }
}

async fn read(
    runtime: &NativeRuntime,
    served: &Served<'_>,
    connection: &OpContext,
    auth: Option<&Authenticated>,
    request: &RequestFrame3,
    asked: &Cell<usize>,
) -> Result<ReadReply, ErrorBody> {
    AdmittedRead::admit(served, connection, auth, request, COMMIT)?
        .run_events(|caller, run, last, max_bytes| {
            asked.set(asked.get() + 1);
            assert_eq!(max_bytes, MAX_STREAMED_RESULT_BYTES);
            runtime.read_event_array(caller, run, last, max_bytes)
        })
        .await
}

#[test]
fn joined_events_keep_sequence_tail_and_project_scope_for_owner_and_task() {
    within(|| async {
        let rows = [event(1, json!(1)), event(2, json!(2)), event(3, json!(3))];
        let fixture = EventFixture::new(&[rows[2].clone(), rows[0].clone(), rows[1].clone()]).await;
        let runtime = fixture.start().await;
        let project = &fixture.served.key;
        let held = task_lease();
        let asked = Cell::new(0);
        for connection in [cli(), session(CallerKind::Mcp, SessionMode::Normal)] {
            let owner_auth = record(&connection, owner(project), None);
            let task_auth = record(
                &connection,
                Caller {
                    project: project.clone(),
                    ..task()
                },
                Some(held.clone()),
            );
            for (auth, lease) in [(&owner_auth, None), (&task_auth, Some(&held))] {
                for (run, count, expected) in [
                    (RUN, None, &rows[..]),
                    (RUN, Some(2), &rows[1..]),
                    (RUN, Some(0), &rows[..0]),
                    (RUN, Some(9), &rows[..]),
                    (ABSENT, None, &rows[..0]),
                    (ABSENT, Some(2), &rows[..0]),
                ] {
                    let found = result(
                        read(
                            &runtime,
                            &served_facts(project, lease, held.expires_at),
                            &connection,
                            Some(auth),
                            &request(run, count),
                            &asked,
                        )
                        .await,
                    );
                    let expected: Vec<_> = expected.iter().map(|row| &row.event).collect();
                    assert_eq!(found, json!(expected));
                }
            }
        }
        assert_eq!(asked.get(), 24);
        fixture.finish(runtime).await;
    });
}

#[test]
fn joined_event_reads_refuse_before_asking_for_storage_and_after_seal() {
    within(|| async {
        let fixture = EventFixture::new(&[event(1, json!(1))]).await;
        let runtime = fixture.start().await;
        let project = &fixture.served.key;
        let connection = cli();
        let auth = record(&connection, owner(project), None);
        let worker_auth = record(
            &connection,
            Caller {
                project: project.clone(),
                ..worker()
            },
            None,
        );
        let foreign_auth = record(&connection, owner(&fixture.foreign.key), None);
        // The connection owner discards its binding on retirement.
        let retired = record(&cli(), owner(project), None);
        let held = task_lease();
        let next = Lease {
            epoch: held.epoch + 1,
            ..held.clone()
        };
        let task_auth = record(
            &connection,
            Caller {
                project: project.clone(),
                ..task()
            },
            Some(held.clone()),
        );
        let served = served_facts(project, None, NOW);
        let asked = Cell::new(0);
        for request in [request(RUN, None), request(RUN, Some(2))] {
            for (label, facts, binding) in [
                ("worker", served, Some(&worker_auth)),
                (
                    "superseded lease",
                    served_facts(project, Some(&next), NOW),
                    Some(&task_auth),
                ),
                (
                    "expired lease",
                    served_facts(project, Some(&held), held.expires_at + 1),
                    Some(&task_auth),
                ),
                ("foreign project", served, Some(&foreign_auth)),
                ("retired binding", served, None),
                ("previous connection's record", served, Some(&retired)),
            ] {
                let reply = read(&runtime, &facts, &connection, binding, &request, &asked).await;
                assert_refused(reply, ErrorCode::NotPermitted, label);
                assert_eq!(asked.get(), 0, "{label} reached the supplier");
            }
            let unbounded = answer(
                &served,
                &connection,
                Some(&auth),
                &request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await;
            assert_refused(
                unbounded,
                ErrorCode::InvalidArguments,
                "lent snapshot cannot read events",
            );
            assert_eq!(asked.get(), 0);
        }
        assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
        for request in [request(RUN, None), request(RUN, Some(2))] {
            let reply = read(
                &runtime,
                &served,
                &connection,
                Some(&auth),
                &request,
                &asked,
            )
            .await;
            assert_refused(reply, ErrorCode::ShuttingDown, "runtime sealed");
        }
        assert_eq!(asked.get(), 2);
        fixture.finish(runtime).await;
    });
}

#[test]
fn joined_events_return_blob_payloads_and_stream_oversized_frames() {
    within(|| async {
        let blob = event(1, json!("b".repeat(65_537)));
        let wide = event(2, json!("w".repeat(MAX_FRAME_BYTES)));
        let rows = [blob, wide];
        let fixture = EventFixture::new(&rows).await;
        let runtime = fixture.start().await;
        let project = &fixture.served.key;
        let connection = cli();
        let auth = record(&connection, owner(project), None);
        let served = served_facts(project, None, NOW);
        let asked = Cell::new(0);

        let tail = read(
            &runtime,
            &served,
            &connection,
            Some(&auth),
            &request(RUN, Some(1)),
            &asked,
        )
        .await
        .expect("the large tail is framed");
        let all = read(
            &runtime,
            &served,
            &connection,
            Some(&auth),
            &request(RUN, None),
            &asked,
        )
        .await
        .expect("the event array is framed");
        for (reply, rows) in [(tail, &rows[1..]), (all, &rows[..])] {
            let mut lines = reply.lines().peekable();
            let mut bytes = Vec::new();
            let mut index = 0;
            loop {
                let line = lines.next().expect("a terminal frame follows the parts");
                assert!(line.len() <= MAX_FRAME_BYTES + 1);
                let wire: Value = serde_json::from_slice(&line).expect("a JSON frame");
                assert_eq!(wire["id"], 7);
                if lines.peek().is_none() {
                    let digest = format!("{:x}", Sha256::digest(&bytes));
                    assert_eq!(wire["commit_seq"], COMMIT);
                    assert_eq!(
                        wire["ok"],
                        json!({
                            "streamed": true, "encoding": "json_utf8", "bytes": bytes.len(), "sha256": digest,
                        })
                    );
                    break;
                }
                let part = &wire["part"];
                assert_eq!(part["n"], index);
                assert_eq!(part["kind"], "result_chunk");
                let chunk = STANDARD
                    .decode(part["data"].as_str().expect("base64 part"))
                    .expect("the result chunk decodes");
                assert!(!chunk.is_empty() && chunk.len() <= MAX_CHUNK_BYTES);
                bytes.extend(chunk);
                index += 1;
            }
            assert!(index > 1);
            let expected =
                serde_json::to_vec(&rows.iter().map(|row| &row.event).collect::<Vec<_>>())
                    .expect("encode the expected events");
            assert!(bytes == expected, "the event bytes survive framing whole");
        }
        assert_eq!(asked.get(), 2);
        fixture.finish(runtime).await;
    });
}

#[test]
fn joined_events_refuse_small_budget_and_never_return_a_partial_damaged_array() {
    within(|| async {
        let rows = [
            event(1, json!("valid first row")),
            event(2, json!("damaged second row")),
        ];
        let fixture = EventFixture::new(&rows).await;
        let project = &fixture.served.key;
        {
            let dir = DataDir::acquire(&fixture.data, &holder()).expect("fixture is offline");
            let db = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal)
                .expect("offline fixture writer");
            assert_eq!(db.execute(
                "UPDATE run_events SET payload = 'broken' WHERE project_id = ?1 AND run_id = ?2 AND seq = 2",
                (project, RUN),
            ).expect("damage only the second fixture event"), 1);
        }
        let runtime = fixture.start().await;
        let connection = cli();
        let auth = record(&connection, owner(project), None);
        let served = served_facts(project, None, NOW);
        let request = request(RUN, None);
        let error = AdmittedRead::admit(&served, &connection, Some(&auth), &request, COMMIT)
            .expect("the event read is admitted")
            .run_events(|caller, run, last, max_bytes| {
                assert_eq!(max_bytes, MAX_STREAMED_RESULT_BYTES);
                runtime.read_event_array(caller, run, last, 64)
            })
            .await
            .expect_err("the stored selection exceeds the smaller bound");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(
            error.message.as_str(),
            "run run_a: the result is more than the 100663296-byte local transport bound",
        );
        let asked = Cell::new(0);
        let error = read(
            &runtime,
            &served,
            &connection,
            Some(&auth),
            &request,
            &asked,
        )
        .await
        .expect_err("damage fails the entire read");
        assert_eq!(error.code, ErrorCode::General);
        // A storage failure of a read is reported as the other event replies do.
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(error.message.as_str(), "storage operation failed");
        assert_eq!(asked.get(), 1);
        fixture.finish(runtime).await;
    });
}

/// A generic failure of the storage read answers as the standalone handler
/// answers a run file it cannot read: unknown, with the same code, and the
/// storage text stays sanitized.
#[test]
fn joined_event_read_failures_match_the_standalone_handlers() {
    within(|| async {
        let fixture = EventFixture::new(&[event(1, json!(1))]).await;
        let project = &fixture.served.key;
        let legacy = legacy_handler(fixture.root.path()).await;
        // A directory where the 1.0 run file was.
        let path = Paths::new(fixture.root.path())
            .run_events_path(RUN)
            .expect("an invented JSONL path");
        std::fs::remove_file(&path).expect("remove the invented legacy event");
        std::fs::create_dir(&path).expect("make the legacy event file unreadable");
        let connection = cli();
        let auth = record(&connection, owner(project), None);
        let served = served_facts(project, None, NOW);
        for request in [request(RUN, None), request(RUN, Some(2))] {
            let expected = standalone_failure(&legacy, &request).await;
            assert_eq!(
                (expected.code, expected.execution),
                (ErrorCode::General, Execution::Unknown)
            );
            let reply = AdmittedRead::admit(&served, &connection, Some(&auth), &request, COMMIT)
                .expect("the event read is admitted")
                .run_events(|_, _, _, _| {
                    std::future::ready(Err(NativeReadError::Store(StoreError::Backend(
                        orch_core::Error::other("invented storage failure"),
                    ))))
                })
                .await;
            assert_eq!(
                reply.expect_err("a failed event read gives no array"),
                ErrorBody::new(
                    expected.code,
                    "storage operation failed",
                    expected.execution
                )
            );
        }
    });
}

#[test]
fn joined_stop_settles_an_event_read_waiting_for_a_reader_and_releases_the_directory() {
    within(|| async {
        let fixture = EventFixture::new(&[event(1, json!(1))]).await;
        let runtime = fixture.start().await;
        let project = &fixture.served.key;
        // Lend all the snapshots to admitted jobs until released. The next
        // read is a real event read which cannot yet get a snapshot.
        let readers = orch_infra::sqlite::StorageOptions::default().read_connections;
        let mut held = Vec::new();
        for _ in 0..readers {
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = tokio::sync::oneshot::channel();
            let read = runtime.read(owner(project), move |_| {
                Box::pin(async move {
                    entered
                        .send(())
                        .expect("the test is waiting for the snapshot");
                    wait.await.expect("the test releases the snapshot");
                })
            });
            ready.await.expect("the runtime lent the snapshot");
            held.push((release, read));
        }
        let connection = cli();
        let auth = record(&connection, owner(project), None);
        let served = served_facts(project, None, NOW);
        let request = request(RUN, None);
        let admitted = AdmittedRead::admit(&served, &connection, Some(&auth), &request, COMMIT)
            .expect("the event read is admitted");
        // Register the real job before consuming the runtime. Its future
        // owns the reply receiver, so it does not retain the runtime.
        let job = runtime.read_event_array(
            owner(project),
            RUN.to_owned(),
            None,
            MAX_STREAMED_RESULT_BYTES,
        );
        let mut event_read = Box::pin(admitted.run_events(move |caller, run, last, bytes| {
            assert_eq!(caller, owner(project));
            assert_eq!(
                (run.as_str(), last, bytes),
                (RUN, None, MAX_STREAMED_RESULT_BYTES)
            );
            job
        }));
        // Stop's drain opens a snapshot of its own before it closes storage. In
        // a queue with room it would wait behind the event read, and a snapshot
        // released for being idle would then serve that read. So fill the queue:
        // the drain is refused at once and Stop closes storage while the event
        // read still waits.
        let waiting: Vec<_> = (1..readers)
            .map(|_| runtime.read(owner(project), |_| Box::pin(async {})))
            .collect();
        let Err(NativeReadError::Store(full)) =
            runtime.read(owner(project), |_| Box::pin(async {})).await
        else {
            panic!("the queue holds one waiting read for each reader");
        };
        assert_eq!(read_error(&full).code, ErrorCode::Overloaded);
        std::future::poll_fn(|cx| {
            assert!(
                std::future::Future::poll(event_read.as_mut(), cx).is_pending(),
                "the event job must wait for a reader"
            );
            std::task::Poll::Ready(())
        })
        .await;
        let mut stop = runtime.stop();
        let error = event_read
            .await
            .expect_err("Stop interrupts the waiting event read");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(error.message.as_str(), "storage operation failed");
        for read in waiting {
            assert!(read.await.is_err(), "Stop serves no waiting read");
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), stop.wait())
                .await
                .is_err()
        );
        for (release, read) in held {
            release
                .send(())
                .expect("the admitted job still owns its gate");
            read.await.expect("the held read settles");
        }
        let outcome = stop.wait().await.as_ref().expect("Stop settles the reads");
        assert!(outcome.workspace_outstanding.is_empty());
        fixture.assert_reopened();
    });
}

/// `logs.follow` observes the live bus, so the admission shared by the snapshot
/// and event array reads refuses it. The name predates the event reads and stays
/// because hosted CI is asked for this case by name.
#[test]
fn a_running_joined_owner_has_no_event_or_log_read_yet() {
    within(|| async {
        let fixture = fixture().await;
        let project = fixture.served.key.as_str();
        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let connection = cli();
        let owner_record = record(&connection, owner(project), None);
        let asked = Cell::new(0);
        let reply = answer(
            &served_facts(project, None, NOW),
            &connection,
            Some(&owner_record),
            &frame("logs.follow", json!({})),
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::InvalidArguments, "logs.follow");
        assert_eq!(asked.get(), 0, "a refused read asks for no snapshot");
        stop_and_reopen(runtime, &fixture.data).await;
    });
}
