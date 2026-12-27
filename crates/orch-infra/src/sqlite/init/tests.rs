//! Invented project identities in fresh temporary data directories.
use super::*;
use crate::sqlite::{SqliteStorage, StorageOptions, test_data};
use orch_core::store::{Caller, EntityKind, Principal, Storage};
use std::collections::BTreeMap;
use std::sync::Arc;

const CLAIM: Claim<'static> = Claim {
    project_id: "invented-0123456789ab",
    project_dir: "/synthetic/invented",
    name: "invented",
};

fn seen(data: &DataDir, claim: &Claim<'_>) -> Ownership {
    inspect(data.root(), &data.database_path(), claim).unwrap()
}

fn raw(data: &DataDir) -> Connection {
    Connection::open(data.database_path()).unwrap()
}

fn count(connection: &Connection, table: &str) -> i64 {
    connection
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

/// The database files by name and content. SQLite's `-shm` index is not state.
fn files(data: &DataDir) -> BTreeMap<&'static str, Vec<u8>> {
    ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"]
        .into_iter()
        .filter_map(|name| {
            let path = data.database_path().with_file_name(name);
            std::fs::read(path).ok().map(|bytes| (name, bytes))
        })
        .collect()
}

fn refused(data: &DataDir, claim: &Claim<'_>, reason: &str) {
    let before = files(data);
    let found = seen(data, claim);
    assert!(
        matches!(found, Ownership::Foreign(why) if why.contains(reason)),
        "{found:?} for {reason}"
    );
    assert_eq!(files(data), before, "{reason}");
}

#[tokio::test]
async fn the_seed_is_readable_through_the_storage_port() {
    let (_temp, data) = test_data();
    assert_eq!(
        seen(&data, &CLAIM),
        Ownership::Foreign("it has no database")
    );
    seed(&data, &CLAIM, true).unwrap();
    assert_eq!(seen(&data, &CLAIM), Ownership::Owned(true));
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let view = storage
        .read(Caller {
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
            project: CLAIM.project_id.into(),
        })
        .await
        .unwrap();
    let template = view
        .get(EntityKind::Template, "default")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        template.entity,
        Entity::Template(TemplateEntry {
            name: "default".into(),
            body: default_prompt_template(),
        })
    );
    let policy = view
        .get(EntityKind::Config, "preapproval")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        policy.entity,
        Entity::Config(ConfigEntry {
            key: "preapproval".into(),
            value: "true".into(),
        })
    );
    drop(view);
    storage.close().await.unwrap();
}

#[test]
fn the_seed_is_one_transaction() {
    let (_temp, data) = test_data();
    SEED_FAULT.set(true);
    let error = seed(&data, &CLAIM, true).unwrap_err().to_string();
    assert!(error.contains("synthetic policy fault"), "{error}");
    let connection = raw(&data);
    for table in ["projects", "templates", "project_config", "counters"] {
        assert_eq!(count(&connection, table), 0, "{table}");
    }
    assert_eq!(count(&connection, "daemon_config"), 1, "only the lineage");
    drop(connection);
    let before = files(&data);
    assert!(seed(&data, &CLAIM, true).is_err());
    assert_eq!(files(&data), before);
    assert_eq!(
        seen(&data, &CLAIM),
        Ownership::Foreign("its database has no project")
    );
}

#[test]
fn a_second_seed_is_refused_and_keeps_the_stored_policy() {
    let (_temp, data) = test_data();
    seed(&data, &CLAIM, false).unwrap();
    let before = files(&data);
    assert!(seed(&data, &CLAIM, true).is_err());
    assert_eq!(files(&data), before);
    assert_eq!(seen(&data, &CLAIM), Ownership::Owned(false));
    for table in ["projects", "templates", "project_config"] {
        assert_eq!(count(&raw(&data), table), 1, "{table}");
    }
}

#[test]
fn another_owner_is_refused_and_nothing_is_written() {
    let (_temp, data) = test_data();
    seed(&data, &CLAIM, true).unwrap();
    let other = Claim {
        project_id: "other-0123456789ab",
        ..CLAIM
    };
    refused(&data, &other, "another project");
    let moved = Claim {
        project_dir: "/synthetic/copied",
        ..CLAIM
    };
    refused(&data, &moved, "another project directory");
    for (sql, reason) in [
        (
            "UPDATE project_config SET value='maybe'",
            "preapproval policy",
        ),
        (
            "DELETE FROM daemon_config WHERE key='project-directory'",
            "another project directory",
        ),
        (
            "INSERT INTO projects VALUES('q','q','second','active',0,1)",
            "another project",
        ),
        ("DELETE FROM projects", "no project"),
    ] {
        raw(&data).execute_batch(sql).unwrap();
        refused(&data, &CLAIM, reason);
    }
}

#[test]
fn state_that_is_not_a_project_is_refused_unchanged() {
    for (sql, reason) in [
        ("CREATE TABLE theirs(x)", "not an orch database"),
        ("PRAGMA user_version=999", "newer schema"),
    ] {
        let (_temp, data) = test_data();
        raw(&data).execute_batch(sql).unwrap();
        refused(&data, &CLAIM, reason);
    }
}

#[test]
fn sqlite_files_from_incomplete_creation_block_seeding() {
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        let (_temp, data) = test_data();
        data.root().create_file(name).unwrap();
        let before = files(&data);
        assert!(seed(&data, &CLAIM, true).is_err());
        assert_eq!(files(&data), before);
    }
}

#[test]
fn seeding_refuses_each_interrupted_migration_prefix() {
    for version in 1..=migrations::SCHEMA_VERSION {
        let (_temp, data) = test_data();
        let mut connection =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Full).unwrap();
        migrations::apply_migrations(
            &data,
            &mut connection,
            &migrations::SHIPPED_STEPS[..version],
            migrations::DiskSpace::read(&data).unwrap(),
        )
        .unwrap();
        drop(connection);
        let before = files(&data);
        assert!(seed(&data, &CLAIM, true).is_err(), "{version}");
        assert_eq!(files(&data), before, "{version}");
    }
}

/// Rows committed only into the log, as a process that died leaves them.
#[test]
fn rows_that_are_only_in_the_log_are_read_without_writing() {
    let (_temp, source) = test_data();
    let mut writer = open_connection(&source, ConnectionRole::Writer, Synchronous::Full).unwrap();
    migrations::migrate(&source, &mut writer).unwrap();
    writer
        .execute_batch(
            "PRAGMA wal_checkpoint(TRUNCATE);
             INSERT INTO projects VALUES('invented-0123456789ab','invented-0123456789ab','invented','active',0,1);
             INSERT INTO daemon_config VALUES('project-directory','/synthetic/invented',1);",
        )
        .unwrap();
    let (_other, copy) = test_data();
    for (name, bytes) in files(&source) {
        let path = copy.database_path().with_file_name(name);
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .unwrap();
    }
    drop(writer);
    assert!(!files(&copy)["orch.db-wal"].is_empty());
    let before = files(&copy);
    assert_eq!(seen(&copy, &CLAIM), Ownership::Owned(false));
    assert_eq!(files(&copy), before);
}

#[test]
fn a_hot_journal_blocks_read_only_ownership_even_over_an_empty_database() {
    // SQLite's journal header: magic, record count, nonce, then the number of
    // pages the database had before the unfinished transaction.
    let journal = |pages: u32| {
        let mut header = vec![0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7];
        for field in [0, 0, pages, 512, 4096] {
            header.extend(u32::to_be_bytes(field));
        }
        header.resize(512, 0);
        header
    };
    let (_temp, data) = test_data();
    let database = data.database_path();
    let beside = database.with_file_name("orch.db-journal");
    std::fs::write(&database, [1; 4096]).unwrap();
    std::fs::write(&beside, journal(0)).unwrap();
    refused(&data, &CLAIM, "rollback journal");
    std::fs::write(&beside, journal(3)).unwrap();
    refused(&data, &CLAIM, "rollback journal");
}
