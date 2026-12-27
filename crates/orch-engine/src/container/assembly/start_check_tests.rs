//! The start check of the joined build (R121), on invented folders. `record`
//! opens storage alone. `joined` starts the joined owner, so it is not run
//! locally.
//!
//! Nothing is given out here: no dispatch is ever asked for.

use std::{path::Path, sync::Arc};

use orch_core::{
    error::{Error, Result},
    store::{Caller, Principal},
};
use orch_infra::{
    data_dir::DataDir,
    sqlite::{SqliteStorage, StorageOptions},
};

use super::tests::{fixture_root, holder};

fn caller() -> Caller {
    Caller {
        project: "synthetic-start-check".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

fn open(data: &Arc<DataDir>) -> SqliteStorage {
    SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap()
}

fn invented_data(root: &Path) -> Arc<DataDir> {
    Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap())
}

mod record {
    use std::sync::mpsc;

    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

    use super::super::start_check::{self, RecordedImport, StartCheck};
    use super::*;

    /// A migrated database holding only what `sql` adds.
    async fn database(root: &Path, sql: &str) -> Arc<DataDir> {
        let data = invented_data(root);
        open(&data).close().await.unwrap();
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
        data
    }

    /// A check that hands over what it was lent and then answers.
    fn answering(answer: fn() -> Result<()>) -> (StartCheck, mpsc::Receiver<RecordedImport>) {
        let (lend, lent) = mpsc::channel();
        let check: StartCheck = Box::new(move |imported| {
            lend.send(imported).unwrap();
            Box::pin(async move { answer() })
        });
        (check, lent)
    }

    #[tokio::test]
    async fn a_database_no_import_wrote_lends_no_record_and_stays_open() {
        let root = fixture_root();
        let storage = open(&database(root.path(), "").await);
        let (check, lent) = answering(|| Ok(()));

        start_check::run(&storage, caller(), check).await.unwrap();

        assert_eq!(lent.try_recv().unwrap(), None);
        storage.database_status(caller()).await.unwrap();
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_refusal_is_lent_the_recorded_import_and_lets_the_directory_go() {
        let root = fixture_root();
        let data = database(
            root.path(),
            r#"INSERT INTO daemon_config(key,value,revision) VALUES(
                   'import-complete:v1:synthetic-start-check',
                   '{"version":1,"project_id":"synthetic-start-check","project_dir_dev":7,"project_dir_ino":9,"completed_at":1700000000000,"legacy_files":["state.json"]}',
                   1);
               INSERT INTO daemon_config(key,value,revision)
                   VALUES('project-directory','/synthetic/recorded-project',1);
               INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at)
                   VALUES('synthetic-start-check','legacy_file_v1','["state.json",11]',
                          hex(zeroblob(32)),1700000000000);"#,
        )
        .await;
        let storage = open(&data);
        let (check, lent) = answering(|| Err(Error::other("synthetic refusal")));

        let refused = start_check::run(&storage, caller(), check)
            .await
            .unwrap_err();

        assert_eq!(refused.to_string(), "synthetic refusal");
        let (complete, files) = lent.try_recv().unwrap().expect("the recorded import");
        assert_eq!(complete.completed_at, 1_700_000_000_000);
        assert_eq!(files.len(), 1);
        assert_eq!((files[0].path.as_str(), files[0].size), ("state.json", 11));
        assert!(storage.database_status(caller()).await.is_err());
        assert_eq!(
            Arc::strong_count(&data),
            1,
            "storage still holds the folder"
        );
    }

    #[tokio::test]
    async fn a_record_that_cannot_be_read_refuses_without_asking_the_check() {
        let root = fixture_root();
        let data = database(
            root.path(),
            "INSERT INTO daemon_config(key,value,revision) VALUES(
                 'import-complete:v1:synthetic-start-check','not a record',1);",
        )
        .await;
        let storage = open(&data);
        let (check, lent) = answering(|| Ok(()));

        let refused = start_check::run(&storage, caller(), check)
            .await
            .unwrap_err();

        assert!(
            refused.to_string().contains("damaged import record"),
            "{refused}"
        );
        assert!(lent.try_recv().is_err(), "the check was asked");
        assert!(storage.database_status(caller()).await.is_err());
        assert_eq!(
            Arc::strong_count(&data),
            1,
            "storage still holds the folder"
        );
    }
}

mod joined {
    use std::collections::BTreeSet;

    use orch_core::store::{
        Entity, EntityKind, Filter, Lane, PageRequest, Storage, StorageExt,
        leases::{ClaimOutcome, NewLease},
    };
    use orch_domain::{AgentStatus, RunStatus, TaskStatus, WorkspaceMode};

    use super::super::start_checked;
    use super::*;

    const TASK: &str = "tsk_stchk001";
    const AGENT: &str = "agt_stchk001";
    const RUN: &str = "run_stchk001";

    /// What a start writes when it recovers, each read printed: the restart
    /// session, then the task, the agent, every run, the leases and the intents.
    async fn stored(data: &Arc<DataDir>) -> [String; 6] {
        let storage = open(data);
        let session = storage
            .transaction(caller(), Lane::Maintenance, |unit| {
                unit.get_restart_session()
            })
            .await
            .unwrap();
        let view = storage.read(caller()).await.unwrap();
        let runs = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let rows = [
            format!("{session:?}"),
            format!("{:?}", view.get(EntityKind::Task, TASK).await.unwrap()),
            format!("{:?}", view.get(EntityKind::Agent, AGENT).await.unwrap()),
            format!(
                "{:?}",
                view.list(&runs, &PageRequest::default())
                    .await
                    .unwrap()
                    .items
            ),
            format!("{:?}", view.read_leases().await.unwrap()),
            format!("{:?}", view.read_pending_intents(0, 16).await.unwrap()),
        ];
        drop(view);
        storage.close().await.unwrap();
        rows
    }

    /// The names directly under the project's 1.0 directory.
    fn legacy_names(root: &Path) -> BTreeSet<std::ffi::OsString> {
        std::fs::read_dir(root.join(".orchestry"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    }

    /// One start whose check passes, stopped again, its storage closed.
    async fn start_and_stop(
        root: &Path,
        data: &Arc<DataDir>,
        seed: impl FnOnce(&mut dyn orch_core::store::UnitOfWork) -> orch_core::store::Result<()>
        + Send
        + 'static,
    ) {
        let runtime = start_checked(root, data.clone(), caller(), |_| async { Ok(()) })
            .await
            .unwrap();
        let _ = runtime.shutdown().await;
        runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, seed)
            .await
            .unwrap();
        runtime.inner.storage.close().await.unwrap();
    }

    /// A claimed run that no process holds: the next start that recovers
    /// settles it.
    fn dead_run(unit: &mut dyn orch_core::store::UnitOfWork) -> orch_core::store::Result<()> {
        let mut task = orch_core::test_support::make_task();
        task.id = TASK.into();
        task.status = TaskStatus::Todo;
        task.attempts = 0;
        task.assignee = None;
        task.workspace_mode = Some(WorkspaceMode::Shared);
        let mut agent = orch_core::test_support::make_agent();
        agent.id = AGENT.into();
        agent.adapter = "shell".into();
        agent.status = AgentStatus::Idle;
        agent.current_task = None;
        unit.create(Entity::Task(Box::new(task)))?;
        unit.create(Entity::Agent(Box::new(agent)))?;
        let lease = unit.claim_lease(
            &NewLease {
                task: TASK.into(),
                agent: AGENT.into(),
                run: RUN.into(),
            },
            0,
        )?;
        assert!(matches!(lease, ClaimOutcome::Granted(_)));
        let mut run = orch_core::test_support::make_run();
        run.id = RUN.into();
        run.task_id = TASK.into();
        run.agent_id = AGENT.into();
        run.status = RunStatus::Running;
        // A historical PID without a start identity is dead for R41.
        run.pid = Some(4242);
        unit.create(Entity::Run(Box::new(run)))?;
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_start_recovers_nothing_and_a_passing_one_settles_the_run() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = invented_data(root.path());
        start_and_stop(root.path(), &data, dead_run).await;
        let before = stored(&data).await;
        let names = legacy_names(root.path());

        // One hold of the folder gives one restart session, and the start above
        // used it. Take the folder again, so the refused start could begin one
        // and recover if its check did not stop it.
        drop(data);
        let data = invented_data(root.path());

        let refused = start_checked(root.path(), data.clone(), caller(), |_| async {
            Err(Error::other("synthetic refusal"))
        })
        .await
        .err()
        .expect("a refused check started the owner");

        assert_eq!(refused.to_string(), "synthetic refusal");
        assert_eq!(
            Arc::strong_count(&data),
            1,
            "the refused start holds the folder"
        );
        assert_eq!(stored(&data).await, before);
        assert_eq!(legacy_names(root.path()), names);

        // The same rows under a passing check: a new session, and the run is
        // settled. So the comparison above can fail.
        start_and_stop(root.path(), &data, |_| Ok(())).await;
        let after = stored(&data).await;
        assert_ne!(after[0], before[0], "no new restart session");
        assert_ne!(after[3], before[3], "the dead run was not settled");
    }
}
