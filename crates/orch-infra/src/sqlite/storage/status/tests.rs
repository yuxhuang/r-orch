//! The R72 records under a concurrent writer and behind the owner check. Both
//! need the reader connection's hook, so they cannot use the public storage.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use orch_core::store::{Entity, Lane, Principal, StorageExt};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

use super::super::tests::without_admission_expiry;
use super::*;

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

async fn task(storage: &SqliteStorage, id: &str) {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    storage
        .transaction(owner(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// One change to each fact the records are read from.
fn change_every_record(path: &std::path::Path) {
    let writer = rusqlite::Connection::open(path).unwrap();
    writer
        .execute_batch(
            "BEGIN;
             INSERT INTO task_labels(project_id,task_id,label) VALUES('p','first','late');
             INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
             VALUES('late','local_owner','synthetic',0);
             INSERT INTO daemon_config(key,value,revision)
             VALUES('generation','Ab_-0Ab_-0Ab_-0Ab_-0z',1);
             INSERT INTO maintenance_jobs(project_id,job,lineage,due_at,submission,step,pass_due,at)
             VALUES('p','leases.expire','00000000000000000000000000000000',10001,1,'complete',NULL,1);
             INSERT INTO daemon_config(key,value,revision)
             VALUES('import-complete:v1:p','{\"version\":1,\"project_id\":\"p\",\"project_dir_dev\":1,\"project_dir_ino\":2,\"completed_at\":3,\"legacy_files\":[]}',1);
             COMMIT;",
        )
        .unwrap();
}

#[tokio::test]
async fn a_writer_that_commits_during_the_read_changes_no_part_of_it() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let path = data.database_path();
    let armed = Arc::new(AtomicBool::new(false));
    let once = armed.clone();
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |connection| {
                let once = once.clone();
                let path = path.clone();
                connection
                    .authorizer(Some(move |ctx: AuthContext<'_>| {
                        // The last query of the database-wide facts: every
                        // record below it is still to be read.
                        if let AuthAction::Pragma {
                            pragma_name: "journal_mode",
                            ..
                        } = ctx.action
                            && once.swap(false, Ordering::SeqCst)
                        {
                            change_every_record(&path);
                        }
                        Authorization::Allow
                    }))
                    .unwrap();
            })),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    task(&storage, "first").await;
    // The shipped schema lacks the expiry job's table.
    rusqlite::Connection::open(data.database_path())
        .unwrap()
        .execute_batch(crate::sqlite::migrations::MAINTENANCE_JOBS_FIXTURE)
        .unwrap();

    armed.store(true, Ordering::SeqCst);
    let during = storage.database_records(owner()).await.unwrap();
    assert!(!armed.load(Ordering::SeqCst), "the writer never ran");
    let after = storage.database_records(owner()).await.unwrap();

    assert_eq!(during.generation, None);
    assert_eq!(during.lease_expiry, None);
    assert_eq!(during.import, None);
    let count = |rows: &[(&str, u64)], name: &str| {
        rows.iter()
            .find(|(table, _)| *table == name)
            .map(|(_, count)| *count)
    };
    assert_eq!(count(&during.project_rows, "task_labels"), Some(0));
    assert_eq!(count(&during.daemon_rows, "identity_tokens"), Some(0));

    assert!(after.generation.is_some());
    assert!(after.lease_expiry.is_some());
    assert!(after.import.is_some());
    assert_eq!(count(&after.project_rows, "task_labels"), Some(1));
    assert_eq!(count(&after.daemon_rows, "identity_tokens"), Some(1));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_worker_or_task_makes_the_reader_run_no_statement() {
    let (_temp, data) = crate::sqlite::test_data();
    let actions = Arc::new(Mutex::new(0_u64));
    let seen = actions.clone();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |connection| {
                let seen = seen.clone();
                connection
                    .authorizer(Some(move |_: AuthContext<'_>| {
                        *seen.lock().unwrap() += 1;
                        Authorization::Allow
                    }))
                    .unwrap();
            })),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    for principal in [
        Principal::Worker {
            identity: "synthetic".into(),
        },
        Principal::Task {
            identity: "synthetic".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: "l".into(),
            epoch: 1,
        },
    ] {
        let caller = Caller {
            principal,
            ..owner()
        };
        let error = storage.database_records(caller).await.unwrap_err();
        assert!(matches!(error, StoreError::Unrepresentable), "{error}");
    }
    assert_eq!(*actions.lock().unwrap(), 0);
    // The same hook does see the owner's read.
    storage.database_records(owner()).await.unwrap();
    assert!(*actions.lock().unwrap() > 0);
    storage.close().await.unwrap();
}
