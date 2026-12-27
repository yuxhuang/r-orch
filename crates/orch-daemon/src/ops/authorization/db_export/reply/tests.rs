use std::path::{Path, PathBuf};
use std::sync::Arc;

use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_infra::data_dir::confined::ConfinedDir;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, DeletionExclusion, ExportBackup, ExportRefusal, ExportRefused, ExportReport,
    ExportSubject, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::db_export::{DbExportArgs, DbExportResult};
use serde_json::{Value, json};

use super::super::DbExportBinding;
use super::{export_error, export_result};
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, assert_refused, session, task, worker};

/// A synthetic stored id.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

struct Fixture {
    storage: SqliteStorage,
    exclusion: DeletionExclusion,
    data: PathBuf,
    out: PathBuf,
    root: tempfile::TempDir,
}

/// An open store whose database holds the served project alone, with or without
/// the stored generation.
fn fixture(seeded: bool) -> Fixture {
    let root = tempfile::tempdir().expect("a temporary data root");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = DataDir::acquire(&root.path().join("data"), &holder).expect("a free data directory");
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("the fixture database opens");
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("a fixture writer")
        .execute(
            "INSERT INTO projects VALUES (?1,?1,'synthetic','active',0,1)",
            [PROJECT],
        )
        .expect("the served project is stored");
    if seeded {
        orch_infra::sqlite::test_support::seed_backup_generation(&root, &data, GENERATION)
            .expect("the never-restored generation is seeded");
    }
    let out = root.path().join("out");
    std::fs::create_dir(&out).expect("the destination directory is made");
    Fixture {
        data: root.path().join("data"),
        out,
        storage,
        exclusion: DeletionExclusion::default(),
        root,
    }
}

impl Fixture {
    async fn export(
        &self,
        caller: Caller,
        to: PathBuf,
    ) -> Result<Result<ExportReport, ExportRefused>, NativeReadError> {
        let storage = self.storage.clone();
        let exclusion = self.exclusion.clone();
        let root = self.root.path().to_path_buf();
        Ok(tokio::task::spawn_blocking(move || {
            storage.export_current_generation(
                caller,
                &exclusion,
                move || ConfinedDir::open(&root).map_err(std::io::Error::other),
                &to,
                |_| Ok(()),
            )
        })
        .await
        .expect("the fixture export returned"))
    }

    fn backups(&self) -> Vec<String> {
        match std::fs::read_dir(self.data.join("backups")) {
            Ok(entries) => entries
                .map(|entry| {
                    entry
                        .expect("an entry")
                        .file_name()
                        .into_string()
                        .expect("a generated name")
                })
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("the backups directory cannot be read: {error}"),
        }
    }
}

fn arguments(to: &Path) -> DbExportArgs {
    serde_json::from_value(json!({"to": to.to_str().expect("an invented UTF-8 path")}))
        .expect("an absolute destination with a file name")
}

fn wire(result: &DbExportResult) -> Value {
    let wire = serde_json::to_value(result).expect("the result serializes");
    let decoded: DbExportResult =
        serde_json::from_value(wire.clone()).expect("the client's decoder takes the result");
    assert_eq!(&decoded, result);
    wire
}

/// Goes through the real space admission, as the backup's test does: the
/// temporary directory's filesystem must keep R85's floor free.
#[tokio::test]
async fn an_admitted_owner_gets_the_settlement_of_a_complete_archive() {
    let f = fixture(true);
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbExportBinding::local_owner(&connection, PROJECT);
    let to = f.out.join("export.tar");

    let result = binding
        .run(PROJECT, &connection, &arguments(&to), |caller, to| {
            f.export(caller, to)
        })
        .await
        .expect("the local owner is admitted, with R85's floor free for the temporary directory");

    let wire = wire(&result);
    assert_eq!(
        wire["bytes"],
        std::fs::metadata(&to).expect("the archive is there").len()
    );
    // What the destination's filesystem proves decides which of the two it is.
    match wire["publication"].as_str() {
        Some("durable") => {
            assert_eq!(wire["backup"], json!({"state": "removed", "name": null}));
            assert_eq!(f.backups(), [""; 0]);
        }
        Some("unconfirmed") => {
            let kept = f.backups();
            assert_eq!(kept.len(), 1, "{kept:?}");
            assert_eq!(
                wire["backup"],
                json!({"state": "retained", "name": kept[0]})
            );
            assert!(
                kept[0].ends_with(&format!("-g{GENERATION}-export")),
                "{kept:?}"
            );
        }
        other => panic!("unexpected publication: {other:?}"),
    }
    f.storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn a_refused_caller_reaches_no_path_and_no_storage() {
    let f = fixture(true);
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let tui = session(CallerKind::Tui, SessionMode::Normal);
    let injected = |caller: Caller| DbExportBinding {
        authenticated: Some(Authenticated {
            session_id: cli.session_id,
            caller,
            lease: None,
        }),
    };
    let mut retired = DbExportBinding::local_owner(&cli, PROJECT);
    retired.retire();
    let cases = [
        ("worker", injected(worker()), &cli, PROJECT),
        ("task", injected(task()), &cli, PROJECT),
        (
            "another project",
            DbExportBinding::local_owner(&cli, PROJECT),
            &cli,
            "other",
        ),
        (
            "read-only",
            DbExportBinding::local_owner(&read_only, PROJECT),
            &read_only,
            PROJECT,
        ),
        (
            "dashboard",
            DbExportBinding::local_owner(&tui, PROJECT),
            &tui,
            PROJECT,
        ),
        ("retired", retired, &cli, PROJECT),
    ];
    let to = f.out.join("export.tar");
    let args = arguments(&to);
    for (what, binding, connection, project) in &cases {
        println!("{what}");
        assert_refused(
            binding
                .run(project, connection, &args, |_, _| async {
                    panic!("refused export reached storage")
                })
                .await,
        );
    }
    assert!(!to.exists());
    assert!(f.backups().is_empty());
    f.storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn a_missing_or_disagreeing_generation_copies_nothing() {
    for disagrees in [false, true] {
        let f = fixture(disagrees);
        if disagrees {
            std::fs::write(f.data.join("generation"), b"Ab_-0Ab_-0Ab_-0Ab_-0y")
                .expect("the disagreeing generation file is written");
        }
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let to = f.out.join("export.tar");
        let error = DbExportBinding::local_owner(&connection, PROJECT)
            .run(PROJECT, &connection, &arguments(&to), |caller, to| {
                f.export(caller, to)
            })
            .await
            .expect_err("no stored generation, no copy");
        assert_eq!(
            (error.code, error.execution, error.message.as_str()),
            (
                ErrorCode::General,
                Execution::NotExecuted,
                "export refused: the generation is not a stored id"
            ),
            "{disagrees}"
        );
        assert!(!to.exists());
        assert!(f.backups().is_empty());
        f.storage.close().await.expect("the storage closes");
    }
}

#[tokio::test]
async fn a_taken_name_is_the_callers_argument_and_a_closed_storage_is_unavailable() {
    let f = fixture(true);
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbExportBinding::local_owner(&connection, PROJECT);
    let to = f.out.join("export.tar");
    std::fs::write(&to, b"the owner's own file").expect("the name is taken");
    let taken = binding
        .run(PROJECT, &connection, &arguments(&to), |caller, to| {
            f.export(caller, to)
        })
        .await
        .expect_err("nothing is replaced");
    assert_eq!(
        (taken.code, taken.execution, taken.message.as_str()),
        (
            ErrorCode::InvalidArguments,
            Execution::NotExecuted,
            "export refused: the destination name exists; nothing was replaced"
        )
    );
    assert_eq!(
        std::fs::read(&to).expect("the file is read back"),
        b"the owner's own file"
    );

    f.storage.close().await.expect("the storage closes");
    let closed = binding
        .run(PROJECT, &connection, &arguments(&to), |caller, to| {
            f.export(caller, to)
        })
        .await
        .expect_err("a closed storage makes no archive");
    assert_eq!(
        (closed.code, closed.execution),
        (ErrorCode::StorageUnavailable, Execution::NotExecuted)
    );
    assert!(f.backups().is_empty());
}

#[tokio::test]
async fn a_lost_or_sealed_runtime_reply_keeps_its_certainty() {
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbExportBinding::local_owner(&connection, PROJECT);
    let args = arguments(Path::new("/invented/export.tar"));
    let ask = async |error: NativeReadError| {
        binding
            .run(PROJECT, &connection, &args, |_, _| async { Err(error) })
            .await
            .expect_err("the supplied runtime refusal")
    };
    let sealed = ask(NativeReadError::Stopping).await;
    assert_eq!(
        (sealed.code, sealed.execution),
        (ErrorCode::ShuttingDown, Execution::NotExecuted)
    );
    assert_refused(Err::<(), _>(ask(NativeReadError::NotPermitted).await));
    let lost = ask(NativeReadError::Store(
        orch_core::error::Error::other("synthetic lost read").into(),
    ))
    .await;
    assert_eq!(
        (lost.code, lost.execution, lost.message.as_str()),
        (
            ErrorCode::General,
            Execution::Unknown,
            "db.export ended without a result"
        )
    );
}

#[test]
fn each_settlement_is_one_publication_and_backup_pair() {
    let digest = "ab".repeat(32);
    let name = String::from("synthetic-export");
    let report = |backup| ExportReport {
        bytes: 1536,
        manifest_sha256: digest.parse().expect("an invented digest"),
        backup,
    };
    for (backup, publication, state) in [
        (ExportBackup::Removed, "durable", json!(null)),
        (
            ExportBackup::CleanupFailed { name: name.clone() },
            "durable",
            json!("cleanup_failed"),
        ),
        (
            ExportBackup::Retained { name: name.clone() },
            "unconfirmed",
            json!("retained"),
        ),
        (
            ExportBackup::PublicationUnconfirmed { name: name.clone() },
            "unconfirmed",
            json!("retained"),
        ),
    ] {
        let expected = if state.is_null() {
            json!({"state": "removed", "name": null})
        } else {
            json!({"state": state, "name": name})
        };
        let result = export_result(report(backup)).expect("the report converts");
        assert_eq!(
            wire(&result),
            json!({
                "publication": publication,
                "bytes": 1536,
                "manifest_sha256": digest,
                "backup": expected,
            })
        );
    }
    let unsafe_name = ExportBackup::Retained {
        name: "../outside".into(),
    };
    assert!(export_result(report(unsafe_name)).is_none());
}

#[test]
fn a_refusal_says_whether_anything_may_remain() {
    use orch_infra::sqlite::DestinationFault;

    let cases = [
        (
            ExportRefusal::Space {
                subject: ExportSubject::Destination,
                needed: 2,
                free: 1,
            },
            ErrorCode::QuotaExceeded,
        ),
        (
            ExportRefusal::Unmeasured {
                subject: ExportSubject::Workspaces,
            },
            ErrorCode::General,
        ),
        (
            ExportRefusal::Destination(DestinationFault::Missing),
            ErrorCode::InvalidArguments,
        ),
        (ExportRefusal::Busy, ErrorCode::Overloaded),
        (ExportRefusal::Sealed, ErrorCode::ShuttingDown),
        (ExportRefusal::Stopped, ErrorCode::ShuttingDown),
        (ExportRefusal::Unavailable, ErrorCode::StorageUnavailable),
        (ExportRefusal::Generation, ErrorCode::General),
        (ExportRefusal::Project, ErrorCode::General),
        (ExportRefusal::Failed, ErrorCode::General),
    ];
    for (why, code) in cases {
        let body = export_error(ExportRefused {
            why: why.clone(),
            backup_removed: true,
            backup_name: None,
        });
        assert_eq!((body.code, body.execution), (code, Execution::NotExecuted));
        assert_eq!(body.message.as_str(), why.to_string());

        for (backup_name, left) in [
            (Some("synthetic-export"), "backups/synthetic-export"),
            (None, "the temporary backup"),
        ] {
            let body = export_error(ExportRefused {
                why: why.clone(),
                backup_removed: false,
                backup_name: backup_name.map(str::to_owned),
            });
            assert_eq!((body.code, body.execution), (code, Execution::Unknown));
            assert_eq!(
                body.message.as_str(),
                format!("{why}; removal of {left} is unconfirmed")
            );
        }
    }
    let not_owner = export_error(ExportRefused {
        why: ExportRefusal::NotOwner,
        backup_removed: true,
        backup_name: None,
    });
    assert_refused(Err::<(), _>(not_owner));
}
