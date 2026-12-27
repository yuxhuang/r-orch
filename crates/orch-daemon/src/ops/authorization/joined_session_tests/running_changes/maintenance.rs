use std::future::poll_fn;
use std::path::PathBuf;
use std::sync::Arc;
use std::task::Poll;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_engine::container::OperationBoundary;
use orch_proto::ops::results::ExpiryReport;

use super::{
    Authenticated, Caller, CallerKind, ConnectionRole, DataDir, Entity, EntityKind, ErrorBody,
    ErrorCode, Executed, Execution, Filter, Lane, NOW, NativeReadError, NativeRuntime, OTHER,
    OpContext, PageRequest, Paths, RequestFrame3, Served, ServedProject, SessionMode, Storage,
    StorageExt, Synchronous, holder, json, open_connection, open_storage, owner, session, start,
    stop_and_reopen, task, within,
};
use crate::ops::authorization::joined_changes::controls::with_write_hints;
use crate::ops::authorization::joined_changes::maintenance::expire_context;
use crate::ops::authorization::tests::worker;

fn request() -> RequestFrame3 {
    RequestFrame3::parse(
        &json!({
            "id": 1, "key": "synthetic-expiry-key",
            "req": {"op": "maintenance.expire_context", "args": {}}
        })
        .to_string(),
    )
    .expect("a series accepts an ignored key")
}

fn context(key: &str, value: &str, expires: Option<i64>) -> ContextEntry {
    ContextEntry {
        key: key.into(),
        value: value.into(),
        created_at: iso_from_epoch_ms(NOW - 1_000),
        updated_at: iso_from_epoch_ms(NOW - 1_000),
        ttl_ms: None,
        expires_at: expires.map(iso_from_epoch_ms),
    }
}

fn assert_applied(outcome: Result<Executed, ErrorBody>, removed: u64) {
    let Executed::Applied(body) = outcome.expect("the sweep replies successfully") else {
        panic!("a series should never replay");
    };
    let report: ExpiryReport = serde_json::from_str(&body).expect("decode the expiry report");
    assert_eq!(report, ExpiryReport { removed });
    assert_eq!(body, json!({ "removed": removed }).to_string());
}

fn assert_refused(result: Result<Executed, ErrorBody>, code: ErrorCode, execution: Execution) {
    let error = result.expect_err("the sweep does not return a success count");
    assert_eq!(error.code, code);
    assert_eq!(error.execution, execution);
}

struct Fixture {
    root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
    runtime: NativeRuntime,
    connection: OpContext,
    authenticated: Authenticated,
}

impl Fixture {
    async fn new(expired: usize) -> Self {
        let root = tempfile::tempdir().expect("create an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");
        let decoy = Paths::new(root.path())
            .context_path("file-only")
            .expect("valid decoy key");
        std::fs::create_dir_all(decoy.parent().expect("decoy has a parent"))
            .expect("create context decoy directory");
        std::fs::write(&decoy, Self::decoy()).expect("write the invented decoy");

        let storage = open_storage(&data);
        storage
            .transaction(owner(&served.key), Lane::Entities, move |unit| {
                for n in 0..expired {
                    unit.create(Entity::Context(context(
                        &format!("due{n:03}"),
                        "served",
                        Some(NOW - 1),
                    )))?;
                }
                unit.create(Entity::Context(context("equal", "boundary", Some(NOW))))?;
                Ok(())
            })
            .await
            .expect("seed the served project");
        storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                unit.create(Entity::Context(context("due000", "other", Some(NOW - 1))))
            })
            .await
            .expect("seed the same key in another project");
        storage.close().await.expect("fixture seeding closes");
        drop(storage);

        let runtime = start(root.path(), &data, &served).await;
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: owner(&served.key),
            lease: None,
        };
        Self {
            root,
            data,
            served,
            runtime,
            connection,
            authenticated,
        }
    }

    fn decoy() -> Vec<u8> {
        serde_json::to_vec(&context("file-only", "decoy", Some(NOW - 1)))
            .expect("encode the invented file decoy")
    }

    fn facts(&self, now_ms: i64) -> Served<'_> {
        Served {
            project: &self.served.key,
            lease: None,
            now_ms,
        }
    }

    async fn run(&self, request: &RequestFrame3, now_ms: i64) -> Result<Executed, ErrorBody> {
        expire_context(
            &self.facts(now_ms),
            &self.connection,
            Some(&self.authenticated),
            request,
            |caller, now| self.runtime.expire_context(caller, now),
        )
        .await
    }

    async fn finish(self, expected_keys: &[&str]) {
        stop_and_reopen(self.runtime, &self.data).await;
        let storage = open_storage(&self.data);
        for (project, keys) in [
            (self.served.key.as_str(), expected_keys),
            (OTHER, &["due000"][..]),
        ] {
            let view = storage.read(owner(project)).await.expect("reopen project");
            let rows = view
                .list(&Filter::Context { live_at: None }, &PageRequest::default())
                .await
                .expect("read stored context")
                .items;
            assert_eq!(
                rows.iter().map(|row| row.entity.id()).collect::<Vec<_>>(),
                keys
            );
            if project == OTHER {
                assert_eq!(
                    rows[0].entity,
                    Entity::Context(context("due000", "other", Some(NOW - 1)))
                );
            }
            assert!(
                view.list(
                    &Filter::Runs {
                        task: None,
                        agent: None,
                        finished_since: None,
                    },
                    &PageRequest::default(),
                )
                .await
                .expect("read all runs")
                .items
                .is_empty()
            );
            assert!(view.read_leases().await.expect("read leases").is_empty());
        }
        storage.close().await.expect("close reopened storage");
        drop(storage);

        let dir = DataDir::acquire(&self.data, &holder()).expect("the data directory is free");
        let conn = open_connection(&dir, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open a read-only connection to count all intents and keys");
        for project in [self.served.key.as_str(), OTHER] {
            let count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM intents WHERE project_id=?1",
                    [project],
                    |row| row.get(0),
                )
                .expect("count intents, including completed intents");
            assert_eq!(count, 0);
            let count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM request_keys WHERE project_id=?1",
                    [project],
                    |row| row.get(0),
                )
                .expect("count stored request keys");
            assert_eq!(count, 0);
        }
        let decoy = Paths::new(self.root.path())
            .context_path("file-only")
            .expect("valid decoy key");
        assert_eq!(std::fs::read(decoy).expect("decoy remains"), Self::decoy());
    }
}

#[test]
fn joined_context_expiry_is_project_local_and_ignores_request_keys() {
    within(|| async {
        let fixture = Fixture::new(101).await;
        let request = request();
        assert_applied(fixture.run(&request, NOW).await, 101);
        assert_applied(fixture.run(&request, NOW).await, 0);
        assert_applied(fixture.run(&request, NOW + 1).await, 1);
        fixture.finish(&[]).await;
    });
}

#[test]
fn joined_context_expiry_hints_once_it_may_have_written() {
    within(|| async {
        let fixture = Fixture::new(1).await;
        let request = request();
        let boundary = Arc::new(OperationBoundary::new());
        let swept = with_write_hints(&boundary, fixture.run(&request, NOW)).await;
        assert_applied(swept.value, 1);
        assert_eq!(swept.commit_seq, 1, "an applied sweep publishes one hint");
        let facts = fixture.facts(NOW);
        let refused = with_write_hints(
            &boundary,
            expire_context(&facts, &fixture.connection, None, &request, |_, _| async {
                panic!("a refused connection cannot reach the sweep")
            }),
        )
        .await;
        assert_refused(
            refused.value,
            ErrorCode::NotPermitted,
            Execution::NotExecuted,
        );
        assert_eq!(refused.commit_seq, 1, "a refusal publishes none");
        fixture.finish(&["equal"]).await;
    });
}

#[test]
fn joined_context_expiry_refuses_before_supplying_the_sweep() {
    within(|| async {
        let fixture = Fixture::new(1).await;
        let request = request();
        let facts = fixture.facts(NOW);
        let caller = |base: Caller| Caller {
            project: fixture.served.key.clone(),
            ..base
        };
        let task = Authenticated {
            caller: caller(task()),
            ..fixture.authenticated.clone()
        };
        let worker = Authenticated {
            caller: caller(worker()),
            ..fixture.authenticated.clone()
        };
        let foreign = Authenticated {
            caller: owner(OTHER),
            ..fixture.authenticated.clone()
        };
        let stale = Authenticated {
            session_id: fixture.connection.session_id.wrapping_add(1),
            ..fixture.authenticated.clone()
        };
        let mcp = session(CallerKind::Mcp, SessionMode::AllowDestructive);
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        let bound_to = |connection: &OpContext| Authenticated {
            session_id: connection.session_id,
            ..fixture.authenticated.clone()
        };
        for (connection, record) in [
            (&fixture.connection, Some(&task)),
            (&fixture.connection, Some(&worker)),
            (&fixture.connection, Some(&foreign)),
            (&fixture.connection, Some(&stale)),
            (&fixture.connection, None), // Retiring the connection drops its record.
            (&mcp, Some(&bound_to(&mcp))),
            (&read_only, Some(&bound_to(&read_only))),
        ] {
            assert_refused(
                expire_context(&facts, connection, record, &request, |_, _| async {
                    panic!("a refused connection cannot reach the sweep")
                })
                .await,
                ErrorCode::NotPermitted,
                Execution::NotExecuted,
            );
        }
        assert!(matches!(
            fixture
                .runtime
                .expire_context(owner(OTHER), iso_from_epoch_ms(NOW))
                .await,
            Err(NativeReadError::NotPermitted)
        ));
        assert!(
            fixture
                .runtime
                .shutdown()
                .await
                .workspace_outstanding
                .is_empty()
        );
        assert_refused(
            fixture.run(&request, NOW).await,
            ErrorCode::ShuttingDown,
            Execution::NotExecuted,
        );
        fixture.finish(&["due000", "equal"]).await;
    });
}

#[test]
fn joined_context_expiry_returns_unknown_after_submission() {
    within(|| async {
        let fixture = Fixture::new(1).await;
        let request = request();
        let facts = fixture.facts(NOW);
        for (submitted, kind, code) in [
            (false, "storage_unavailable", ErrorCode::StorageUnavailable),
            (true, "storage_unavailable", ErrorCode::StorageUnavailable),
            (true, "stop", ErrorCode::ShuttingDown),
        ] {
            let sweep = |caller: Caller, now: String| async move {
                assert_eq!(caller.project, facts.project);
                assert_eq!(now, iso_from_epoch_ms(NOW));
                let error = if kind == "stop" {
                    NativeReadError::Stopping
                } else {
                    NativeReadError::Store(orch_core::Error::other(kind).into())
                };
                if submitted {
                    Ok((0, Some(error)))
                } else {
                    Err(error)
                }
            };
            assert_refused(
                expire_context(
                    &facts,
                    &fixture.connection,
                    Some(&fixture.authenticated),
                    &request,
                    sweep,
                )
                .await,
                code,
                if submitted {
                    Execution::Unknown
                } else {
                    Execution::NotExecuted
                },
            );
        }
        fixture.finish(&["due000", "equal"]).await;
    });
}

/// The code and the sanitized text are those of the failure. Only a failure
/// which may follow a write is unknown and publishes a hint.
#[test]
fn joined_context_expiry_hints_a_failed_sweep_only_once_submitted() {
    within(|| async {
        let fixture = Fixture::new(1).await;
        let request = request();
        let facts = fixture.facts(NOW);
        let boundary = Arc::new(OperationBoundary::new());
        let generic =
            || NativeReadError::Store(orch_core::Error::other("invented storage failure").into());
        let unavailable = || {
            NativeReadError::Store(orch_core::Error::other("storage_unavailable: invented").into())
        };
        let failed =
            |execution| ErrorBody::new(ErrorCode::General, "storage operation failed", execution);
        let lost = |execution| {
            ErrorBody::new(
                ErrorCode::StorageUnavailable,
                "storage unavailable",
                execution,
            )
            .with_hint("restart the daemon")
        };
        // What the sweep answers, the reply, and the hints published by then.
        for (swept, expected, hints) in [
            // The first scan, before any write was submitted.
            (Err(generic()), failed(Execution::NotExecuted), 0),
            (Err(unavailable()), lost(Execution::NotExecuted), 0),
            // The first write, then a later batch, then Stop between batches.
            (Ok((0, Some(generic()))), failed(Execution::Unknown), 1),
            (Ok((0, Some(unavailable()))), lost(Execution::Unknown), 2),
            (Ok((100, Some(generic()))), failed(Execution::Unknown), 3),
            (
                Ok((100, Some(NativeReadError::Stopping))),
                ErrorBody::new(
                    ErrorCode::ShuttingDown,
                    "daemon is stopping",
                    Execution::Unknown,
                ),
                4,
            ),
        ] {
            let reply = with_write_hints(
                &boundary,
                expire_context(
                    &facts,
                    &fixture.connection,
                    Some(&fixture.authenticated),
                    &request,
                    |_, _| std::future::ready(swept),
                ),
            )
            .await;
            assert_eq!(
                reply.value.expect_err("a failed sweep has no count"),
                expected
            );
            assert_eq!(reply.commit_seq, hints, "{expected:?}");
        }
        fixture.finish(&["due000", "equal"]).await;
    });
}

#[test]
fn joined_context_expiry_survives_a_dropped_reply_and_releases_on_stop() {
    within(|| async {
        let fixture = Fixture::new(1).await;
        let request = request();
        {
            let pending = fixture.run(&request, NOW);
            tokio::pin!(pending);
            // The owner registers the job during this poll. The current-thread
            // executor cannot run the job until the reply future is dropped.
            assert!(poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx).is_pending())).await);
        }
        loop {
            let row = fixture
                .runtime
                .read(owner(&fixture.served.key), |view| {
                    Box::pin(view.get(EntityKind::Context, "due000"))
                })
                .await
                .expect("the runtime is open")
                .expect("the snapshot can read context");
            if row.is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
        fixture.finish(&["equal"]).await;
    });
}
