//! Inactive database inspection through admitted owner closures.

use std::time::Instant;

use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::v3::db_status::{DbStatusFrame, DbStatusResult};
use orch_proto::v3::db_verify::{DbVerifyArgs, DbVerifyFrame, DbVerifyResult};
use orch_proto::v3::response::OkFrame3;

use super::*;
use crate::ops::authorization::{
    db_status::DbStatusBinding, db_verify::DbVerifyBinding, joined_reads::native_error,
};

const OTHER: &str = "synthetic-inspection-other";
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

fn status_request() -> DbStatusFrame {
    DbStatusFrame::decode(br#"{"id":7,"req":{"op":"db.status","args":{}}}"#)
        .expect("the literal status request decodes")
}

fn verify_request(args: DbVerifyArgs) -> DbVerifyFrame {
    DbVerifyFrame::decode(
        json!({"id": 7, "req": {"op": "db.verify", "args": args}})
            .to_string()
            .as_bytes(),
    )
    .expect("the literal verification request decodes")
}

async fn assert_no_work(fixture: &Fixture) {
    for project in [&*fixture.served.key, OTHER] {
        let (tasks, runs, leases, saved) = work_state(&fixture.data, &owner(project)).await;
        assert_eq!(
            (tasks, runs, leases, saved),
            (vec![(SEEDED_TASK.to_owned(), 1)], 0, 0, Some(false))
        );
    }
    let directory =
        DataDir::acquire(&fixture.data, &holder()).expect("the fixture directory reopens");
    let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the offline fixture reader opens");
    for project in [&*fixture.served.key, OTHER] {
        let intents: i64 = reader
            .query_row(
                "SELECT count(*) FROM intents WHERE project_id = ?1",
                [project],
                |row| row.get(0),
            )
            .expect("all fixture intents can be counted");
        assert_eq!(intents, 0, "no pending or completed intent in {project}");
    }
}

fn json_body(frame: &OkFrame3) -> Value {
    assert_eq!(frame.commit_seq, COMMIT);
    serde_json::from_str(frame.ok.get()).expect("the reply body is JSON")
}

async fn inspection() {
    let fixture = fixture().await;
    super::super::seed(&fixture.data, OTHER).await;
    let project = &fixture.served.key;
    let args = DbVerifyArgs {
        quick: false,
        blobs: true,
    };
    {
        let directory = DataDir::acquire(&fixture.data, &holder())
            .expect("the seeding writer released the fixture directory");
        let writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the offline fault writer opens");
        writer
            .execute(
                "INSERT INTO daemon_config (key, value, revision) VALUES ('generation', ?1, 1)",
                [GENERATION],
            )
            .expect("the synthetic restore generation is stored");
        writer
            .execute_batch(
                "CREATE TABLE synthetic_check(value INTEGER CHECK(value > 0)) STRICT;
                 PRAGMA ignore_check_constraints=ON;
                 INSERT INTO synthetic_check VALUES (-7);",
            )
            .expect("the synthetic CHECK fault is stored");
    }

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let context = session(CallerKind::Cli, SessionMode::ReadOnly);
    let status = DbStatusBinding::local_owner(&context, project);
    let verify = DbVerifyBinding::local_owner(&context, project);
    let sampled = Cell::new(false);
    let reply = status
        .reply(
            project,
            &context,
            status_request(),
            |caller| {
                assert_eq!(caller, owner(project));
                assert!(
                    sampled.get(),
                    "the ordinal is taken before the records supplier"
                );
                let read = runtime.database_records(caller);
                async move {
                    let (wal, records) = read.await.map_err(native_error)?;
                    assert_eq!(records.generation.as_deref(), Some(GENERATION));
                    Ok((wal, records))
                }
            },
            || {
                sampled.set(true);
                COMMIT
            },
        )
        .await
        .expect("records are available even when a CHECK walk would report damage");
    let body = json_body(&reply);
    let status: DbStatusResult =
        serde_json::from_str(reply.ok.get()).expect("the reply is a database status");
    assert_eq!(
        status.tasks, 1,
        "the duplicate id in the other project does not count"
    );
    assert_eq!(
        status.schema_version as usize,
        orch_infra::sqlite::migrations::SCHEMA_VERSION
    );
    assert_eq!(
        status.oldest_read_ms, None,
        "WAL facts precede this read's pin"
    );
    assert_eq!(body["completeness"], "incomplete");
    assert_eq!(
        body["missing"]
            .as_array()
            .expect("status supplies the missing list")
            .len(),
        8
    );

    let before = Instant::now();
    let reply = verify
        .reply(
            project,
            &context,
            verify_request(args),
            |caller, options| {
                assert_eq!(caller, owner(project));
                assert_eq!(options.rows_per_walk, 1_000_000);
                let budget = std::time::Duration::from_secs(60);
                assert!(options.deadline >= before + budget);
                assert!(options.deadline <= Instant::now() + budget);
                let read = runtime.verify_database(caller, options);
                async move { read.await.map_err(native_error) }
            },
            || COMMIT,
        )
        .await
        .expect("the CHECK fault is reported");
    let body = json_body(&reply);
    assert_eq!(body["findings"], json!([{"kind": "integrity_damage"}]));
    let report: DbVerifyResult =
        serde_json::from_str(reply.ok.get()).expect("the reply is a verification report");
    assert!(!report.is_clean_for(args));
    assert_eq!(
        std::fs::read(&fixture.decoy).expect("the legacy decoy is still readable"),
        fixture.decoy_bytes
    );

    stop_and_reopen(runtime, &fixture.data).await;
    assert_no_work(&fixture).await;
    let store = open_storage(&fixture.data);
    let standalone = verify
        .reply_standalone(
            project,
            &context,
            verify_request(args),
            &store,
            crate::ops::authorization::db_verify::reply::VerifyLimits {
                deadline: Instant::now() + super::super::BOUND,
                rows_per_walk: 1_000_000,
            },
            || COMMIT,
        )
        .await
        .expect("standalone verification reports the same CHECK fault");
    assert_eq!(json_body(&standalone), body);
    store
        .close()
        .await
        .expect("standalone verification storage closes");
}

#[test]
fn joined_status_is_records_only_and_verify_names_the_same_check_damage_as_standalone() {
    within(inspection);
}

#[test]
fn joined_database_bindings_refuse_before_asking_for_an_ordinal_or_supplier() {
    within(|| async {
        let project = "synthetic-inspection";
        let cli = cli();
        let other = session(CallerKind::Mcp, SessionMode::Normal);
        let mut status = DbStatusBinding::local_owner(&cli, project);
        let mut verify = DbVerifyBinding::local_owner(&cli, project);
        let args = DbVerifyArgs {
            quick: true,
            blobs: false,
        };
        for (served, connection, retire) in [
            ("different-project", &cli, false),
            (project, &other, false),
            (project, &cli, true),
        ] {
            if retire {
                status.retire();
                verify.retire();
            }
            let status_error = status
                .reply(
                    served,
                    connection,
                    status_request(),
                    |_| -> std::future::Ready<_> { panic!("refused status reached its supplier") },
                    || panic!("refused status took an ordinal"),
                )
                .await
                .expect_err("the status binding refuses before opening");
            let verify_error = verify
                .reply(
                    served,
                    connection,
                    verify_request(args),
                    |_, _| -> std::future::Ready<_> {
                        panic!("refused verify reached its supplier")
                    },
                    || panic!("refused verify took an ordinal"),
                )
                .await
                .expect_err("the verification binding refuses before opening");
            for error in [status_error, verify_error] {
                assert_eq!(error.code, ErrorCode::NotPermitted);
                assert_eq!(error.execution, Execution::NotExecuted);
            }
        }
    });
}

#[test]
fn joined_record_errors_match_standalone_and_bounded_reports_keep_findings() {
    within(|| async {
        use crate::ops::authorization::db_verify::reply::VerifyLimits;

        let fixture = fixture().await;
        let project = &fixture.served.key;
        super::super::seed(&fixture.data, OTHER).await;
        {
            let directory = DataDir::acquire(&fixture.data, &holder())
                .expect("the seeding writer released the fixture directory");
            let writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
                .expect("the offline fault writer opens");
            writer
                .execute(
                    "INSERT INTO daemon_config (key, value, revision) VALUES ('generation', 'invalid', 1)",
                    [],
                )
                .expect("the malformed generation is stored");
            let names = fixture.data.join("blobs").join("sha256");
            for index in 0..33 {
                std::fs::write(names.join(format!("stray-{index:03}")), b"")
                    .expect("the synthetic stray name is stored");
            }
        }

        let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
        let connection = cli();
        let status = DbStatusBinding::local_owner(&connection, project);
        let verify = DbVerifyBinding::local_owner(&connection, project);
        let limits = VerifyLimits {
            deadline: Instant::now() + super::super::BOUND,
            rows_per_walk: 32,
        };
        let options = orch_infra::sqlite::VerifyOptions {
            quick: false,
            blobs: true,
            deadline: limits.deadline,
            rows_per_walk: limits.rows_per_walk,
        };
        let args = DbVerifyArgs {
            quick: options.quick,
            blobs: options.blobs,
        };
        let joined_error = status
            .reply(
                project,
                &connection,
                status_request(),
                |caller| {
                    let read = runtime.database_records(caller);
                    async move { read.await.map_err(native_error) }
                },
                || COMMIT,
            )
            .await
            .expect_err("the status cannot read the malformed generation");
        let joined_report = verify
            .reply(
                project,
                &connection,
                verify_request(args),
                |caller, daemon_options| {
                    let read = runtime.verify_database(
                        caller,
                        orch_infra::sqlite::VerifyOptions {
                            rows_per_walk: options.rows_per_walk,
                            ..daemon_options
                        },
                    );
                    async move { read.await.map_err(native_error) }
                },
                || COMMIT,
            )
            .await
            .expect("the capped walk returns a report");
        let expired = verify
            .reply(
                project,
                &connection,
                verify_request(args),
                |caller, options| {
                    let read = runtime.verify_database(
                        caller,
                        orch_infra::sqlite::VerifyOptions {
                            deadline: Instant::now(),
                            ..options
                        },
                    );
                    async move { read.await.map_err(native_error) }
                },
                || COMMIT,
            )
            .await
            .expect("the expired walk returns a report");
        assert_eq!(json_body(&expired)["stop"], "snapshot_expired");
        let result: DbVerifyResult = serde_json::from_str(joined_report.ok.get())
            .expect("the capped reply is a verification report");
        assert!(!result.is_clean_for(args));
        assert_eq!(result.findings().len(), 32);
        assert_eq!(json_body(&joined_report)["stop"], "row_limit");

        stop_and_reopen(runtime, &fixture.data).await;
        assert_no_work(&fixture).await;
        let store = open_storage(&fixture.data);
        let standalone_status = status
            .reply_combined(
                project,
                &connection,
                status_request(),
                &store,
                options,
                || COMMIT,
            )
            .await
            .expect("the combined read still returns the verification");
        assert_eq!(
            joined_error,
            standalone_status
                .status
                .expect_err("the combined read cannot supply status")
        );
        assert_eq!(joined_error.execution, Execution::Unknown);
        let standalone = verify
            .reply_standalone(
                project,
                &connection,
                verify_request(args),
                &store,
                limits,
                || COMMIT,
            )
            .await
            .expect("standalone verification returns the capped report");
        assert_eq!(json_body(&joined_report), json_body(&standalone));

        store
            .close()
            .await
            .expect("standalone storage closes before the failure controls");
        let wal_error = status
            .reply_combined(
                project,
                &connection,
                status_request(),
                &store,
                options,
                || COMMIT,
            )
            .await
            .expect_err("closed storage cannot supply the WAL facts");
        let adapter = status
            .reply(
                project,
                &connection,
                status_request(),
                |caller| {
                    use orch_core::store::wal::WalStore;

                    let error = store
                        .wal_backlog(caller)
                        .expect_err("the same closed store refuses the WAL read");
                    std::future::ready(Err(native_error(NativeReadError::Store(error))))
                },
                || COMMIT,
            )
            .await
            .expect_err("the status adapter preserves the WAL failure");
        assert_eq!(adapter, wal_error);
        assert_eq!(adapter.execution, Execution::Unknown);

        let standalone = verify
            .reply_standalone(
                project,
                &connection,
                verify_request(args),
                &store,
                limits,
                || COMMIT,
            )
            .await
            .expect_err("closed storage cannot start a standalone verification");
        let adapter = verify
            .reply(
                project,
                &connection,
                verify_request(args),
                |caller, options| {
                    let store = &store;
                    async move {
                        store
                            .verified_status(caller, project, options)
                            .await
                            .map_err(|error| native_error(NativeReadError::Store(error)))
                    }
                },
                || COMMIT,
            )
            .await
            .expect_err("the verify adapter preserves the pre-report failure");
        assert_eq!(adapter, standalone);
        assert_eq!(adapter.execution, Execution::Unknown);
    });
}

#[test]
fn joined_verify_overload_has_standalone_wire_certainty() {
    within(|| async {
        use orch_core::store::StoreError;

        let root = tempfile::tempdir().expect("a temporary project root");
        std::fs::create_dir(root.path().join(".orchestry"))
            .expect("the project marker directory is created");
        let served = ServedProject::from_root(root.path());
        let project = &served.key;
        let connection = cli();
        let binding = DbVerifyBinding::local_owner(&connection, project);
        let args = DbVerifyArgs {
            quick: true,
            blobs: false,
        };
        // The engine's permit test obtains this refusal from a held verifier.
        // Supply the same error here to exercise the daemon's reply boundary.
        let refusal = StoreError::Backend(orch_core::Error::other("overloaded"));
        let standalone = crate::ops::protocol3::read_error(&refusal);
        let joined = binding
            .reply(
                project,
                &connection,
                verify_request(args),
                |_, _| std::future::ready(Err(native_error(NativeReadError::Store(refusal)))),
                || COMMIT,
            )
            .await
            .expect_err("an overloaded verification returns a wire error");
        assert_eq!(
            (joined.code, joined.execution),
            (ErrorCode::Overloaded, Execution::NotExecuted)
        );
        assert_eq!(joined, standalone);
    });
}
