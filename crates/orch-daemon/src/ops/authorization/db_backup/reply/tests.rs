use std::path::PathBuf;
use std::sync::Arc;

use orch_core::store::Caller;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    BackupRefusal, BackupRefused, ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions,
    Synchronous, open_connection,
};
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};

use super::super::DbBackupBinding;
use super::backup_error;
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, assert_refused, session, task, worker};

/// A synthetic stored id.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

struct Fixture {
    storage: SqliteStorage,
    exclusion: DeletionExclusion,
    backups: PathBuf,
    _root: tempfile::TempDir,
}

/// An open store whose database holds the served project alone.
fn fixture() -> Fixture {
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
    orch_infra::sqlite::test_support::seed_backup_generation(&root, &data, GENERATION)
        .expect("the never-restored generation is seeded");
    Fixture {
        backups: data.database_path().with_file_name("backups"),
        storage,
        exclusion: DeletionExclusion::default(),
        _root: root,
    }
}

impl Fixture {
    async fn back_up(
        &self,
        caller: Caller,
    ) -> Result<Result<String, BackupRefused>, orch_engine::NativeReadError> {
        let storage = self.storage.clone();
        let exclusion = self.exclusion.clone();
        Ok(tokio::task::spawn_blocking(move || {
            storage.backup_current_generation(caller, &exclusion)
        })
        .await
        .expect("the fixture backup returned"))
    }

    fn names(&self) -> Vec<String> {
        std::fs::read_dir(&self.backups)
            .expect("the backups directory is read")
            .map(|entry| {
                entry
                    .expect("an entry")
                    .file_name()
                    .into_string()
                    .expect("a generated name")
            })
            .collect()
    }
}

/// The one test through the real space admission: the temporary directory's
/// filesystem must keep R85's floor free, the larger of 5 GiB and 5%.
#[tokio::test]
async fn an_admitted_owner_gets_the_name_of_a_complete_backup() {
    let f = fixture();
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbBackupBinding::local_owner(&connection, PROJECT);

    let name = binding
        .run(PROJECT, &connection, |caller| f.back_up(caller))
        .await
        .expect("the local owner is admitted, with R85's floor free for the temporary directory");

    let name = serde_json::to_value(name)
        .expect("the backup name serializes")
        .as_str()
        .expect("the backup name is a JSON string")
        .to_owned();
    assert_eq!(f.names(), std::slice::from_ref(&name));
    assert!(name.ends_with(&format!("-g{GENERATION}")), "{name}");
    for file in ["manifest.json", "orch.db"] {
        assert!(f.backups.join(&name).join(file).is_file(), "{file}");
    }
    f.storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn a_refused_caller_reaches_no_storage() {
    let f = fixture();
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let tui = session(CallerKind::Tui, SessionMode::Normal);
    let injected = |caller: Caller| DbBackupBinding {
        authenticated: Some(Authenticated {
            session_id: cli.session_id,
            caller,
            lease: None,
        }),
    };
    let mut retired = DbBackupBinding::local_owner(&cli, PROJECT);
    retired.retire();
    let cases = [
        ("worker", injected(worker()), &cli, PROJECT),
        ("task", injected(task()), &cli, PROJECT),
        (
            "another project",
            DbBackupBinding::local_owner(&cli, PROJECT),
            &cli,
            "other",
        ),
        (
            "read-only",
            DbBackupBinding::local_owner(&read_only, PROJECT),
            &read_only,
            PROJECT,
        ),
        (
            "dashboard",
            DbBackupBinding::local_owner(&tui, PROJECT),
            &tui,
            PROJECT,
        ),
        ("retired", retired, &cli, PROJECT),
    ];
    let ask = async || {
        for (what, binding, connection, project) in &cases {
            println!("{what}");
            assert_refused(
                binding
                    .run(project, connection, |_| async {
                        panic!("refused backup reached storage")
                    })
                    .await,
            );
        }
    };

    ask().await;
    assert!(f.names().is_empty());

    // Storage that was reached would now answer that it is unavailable.
    f.storage.close().await.expect("the storage closes");
    ask().await;
    let admitted = DbBackupBinding::local_owner(&cli, PROJECT)
        .run(PROJECT, &cli, |caller| f.back_up(caller))
        .await
        .expect_err("a closed storage makes no backup");
    assert_eq!(
        (admitted.code, admitted.execution),
        (ErrorCode::StorageUnavailable, Execution::NotExecuted)
    );
    assert!(f.names().is_empty());
}

#[test]
fn a_refusal_says_whether_anything_may_remain() {
    let cases = [
        (
            BackupRefusal::Space { needed: 2, free: 1 },
            ErrorCode::QuotaExceeded,
        ),
        (BackupRefusal::Unavailable, ErrorCode::StorageUnavailable),
        (BackupRefusal::Busy, ErrorCode::Overloaded),
        (BackupRefusal::Sealed, ErrorCode::ShuttingDown),
        (BackupRefusal::Stopped, ErrorCode::ShuttingDown),
        (BackupRefusal::Generation, ErrorCode::General),
        (BackupRefusal::Project, ErrorCode::General),
        (BackupRefusal::Measurement, ErrorCode::General),
        (BackupRefusal::Failed, ErrorCode::General),
    ];
    for (why, code) in cases {
        let body = backup_error(BackupRefused {
            why: why.clone(),
            left: None,
        });
        assert_eq!((body.code, body.execution), (code, Execution::NotExecuted));
        assert_eq!(body.message.as_str(), why.to_string());

        let body = backup_error(BackupRefused {
            why: why.clone(),
            left: Some("synthetic-attempt".into()),
        });
        assert_eq!((body.code, body.execution), (code, Execution::Unknown));
        assert_eq!(
            body.message.as_str(),
            format!("{why}; removal of backups/synthetic-attempt is unconfirmed")
        );
    }
}

/// Mapper coverage only: the refusal is supplied. That the two real entries
/// give one answer is proven beside the joined runtime's backup tests.
#[tokio::test]
async fn a_supplied_refusal_reaches_the_reply_as_the_mapper_gives_it() {
    let f = fixture();
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbBackupBinding::local_owner(&connection, PROJECT);
    for (why, left) in [
        (BackupRefusal::Busy, None),
        (BackupRefusal::Sealed, None),
        (BackupRefusal::Stopped, None),
        (BackupRefusal::Unavailable, None),
        (BackupRefusal::Generation, None),
        (BackupRefusal::Project, None),
        (BackupRefusal::Failed, Some("synthetic-attempt".to_owned())),
    ] {
        let refusal = BackupRefused { why, left };
        let standalone = backup_error(refusal.clone());
        let joined = binding
            .run(PROJECT, &connection, |_| async { Ok(Err(refusal)) })
            .await
            .expect_err("the supplied refusal reaches the caller");
        assert_eq!(
            (joined.code, joined.execution, joined.message),
            (standalone.code, standalone.execution, standalone.message)
        );
    }
    f.storage.close().await.expect("the fixture closes");
}
