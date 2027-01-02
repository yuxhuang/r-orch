//! Inactive planner-statistics maintenance on the ordinary SQLite writer.

use super::*;
use orch_core::store::Lane;

impl SqliteStorage {
    /// Refresh database-wide planner statistics. Only an owner may submit the
    /// operation. An uncertain COMMIT is returned as an error, and a later
    /// invocation may repeat the pass.
    pub async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
        super::outbound::owner(&caller)?;
        self.write_unit(
            caller,
            Lane::Maintenance,
            Box::new(|unit| {
                port(unit.ensure_committable())?;
                // Keep SQLite's default mask, which limits analysis and avoids
                // storing index key samples in sqlite_stat4.
                let result = unit.tx.execute_batch("PRAGMA optimize");
                unit.observed(result.map_err(SqliteError::from))
            }),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::FatalCause;
    use crate::sqlite::test_support::{self, CommitFault};
    use orch_core::store::{ConfigEntry, Principal, StorageExt};
    use rusqlite::{Connection, OpenFlags};
    use std::sync::atomic::AtomicUsize;

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn raw(data: &DataDir) -> Connection {
        Connection::open_with_flags(data.database_path(), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }

    fn stats_tables(conn: &Connection) -> i64 {
        conn.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('sqlite_stat1', 'sqlite_stat4')",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn assert_sample_free_stats(conn: &Connection) {
        let estimate: String = conn
            .query_row(
                "SELECT stat FROM sqlite_stat1 WHERE tbl = 'project_config'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(estimate.split_whitespace().next(), Some("32"));
        let samples: i64 = conn
            .query_row("SELECT count(*) FROM sqlite_stat4", [], |row| row.get(0))
            .unwrap();
        assert_eq!(samples, 0);
    }

    fn config(key: String) -> Entity {
        Entity::Config(ConfigEntry {
            key,
            value: "synthetic value".into(),
        })
    }

    async fn populate(storage: &SqliteStorage) {
        storage
            .transaction(owner(), Lane::Maintenance, |unit| {
                for index in 0..32 {
                    unit.create(config(format!("fixture-{index}")))?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn writes_sample_free_stats_that_survive_repeat_and_reopen() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        populate(&storage).await;
        assert_eq!(stats_tables(&raw(&data)), 0);
        for _ in 0..2 {
            storage.optimize_database(owner()).await.unwrap();
            assert_sample_free_stats(&raw(&data));
        }
        storage.close().await.unwrap();
        let reopened = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        assert_sample_free_stats(&raw(&data));
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn empty_indexes_create_no_statistics_but_bootstrap_rows_do() {
        for remove_bootstrap_rows in [true, false] {
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            if remove_bootstrap_rows {
                storage
                    .write_unit(
                        owner(),
                        Lane::Maintenance,
                        Box::new(|unit| {
                            port(
                                unit.tx
                                    .execute_batch(
                                        "DELETE FROM daemon_config; DELETE FROM identities;",
                                    )
                                    .map_err(SqliteError::from),
                            )
                        }),
                    )
                    .await
                    .unwrap();
            }
            let conn = raw(&data);
            assert_eq!(stats_tables(&conn), 0);
            storage.optimize_database(owner()).await.unwrap();
            if remove_bootstrap_rows {
                assert_eq!(stats_tables(&conn), 0);
            } else {
                // A newly migrated database already has indexed bootstrap rows.
                let tables: i64 = conn
                    .query_row(
                        "SELECT count(DISTINCT tbl) FROM sqlite_stat1
                     WHERE tbl IN ('daemon_config', 'identities')",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(tables, 2);
            }
            storage.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn non_owners_are_refused_before_write_admission() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let admissions = Arc::new(AtomicUsize::new(0));
        let seen = admissions.clone();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                write_admission: Some(Arc::new(move |_, deadline| {
                    seen.fetch_add(1, Ordering::Relaxed);
                    deadline
                })),
                ..Default::default()
            },
        )
        .unwrap();
        populate(&storage).await;
        for principal in [
            Principal::Worker {
                identity: "worker".into(),
            },
            Principal::Task {
                identity: "worker".into(),
                task: "task".into(),
                run: "run".into(),
                lineage: "synthetic".into(),
                epoch: 1,
            },
        ] {
            let result = storage
                .optimize_database(Caller {
                    principal,
                    ..owner()
                })
                .await;
            assert!(
                matches!(result, Err(StoreError::Unrepresentable)),
                "{result:?}"
            );
        }
        assert_eq!(admissions.load(Ordering::Relaxed), 1);
        assert_eq!(stats_tables(&raw(&data)), 0);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn ambiguous_settlement_errors_release_the_claim_lane_and_allow_a_new_pass() {
        for fault in [
            CommitFault::RolledBackUnknown,
            CommitFault::CommittedUnknown,
        ] {
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let (storage, control) = test_support::open(
                data.clone(),
                super::super::tests::without_admission_expiry(),
            )
            .unwrap();
            populate(&storage).await;
            control.arm(fault).unwrap();
            let error = storage.optimize_database(owner()).await.unwrap_err();
            assert_eq!(error.to_string(), "SQLite storage operation failed");
            let conn = raw(&data);
            match fault {
                CommitFault::RolledBackUnknown => assert_eq!(stats_tables(&conn), 0),
                CommitFault::CommittedUnknown => assert_sample_free_stats(&conn),
            }
            // The writer replies before it drops its copy of the episode, so the
            // hold of an unknown outcome can outlive the error for a moment.
            tokio::time::timeout(Duration::from_secs(5), async {
                while storage.failure_state().claims_suppressed() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("claim hold was never released after {fault:?}"));
            // Prove the actual lane can commit through the same writer.
            tokio::time::timeout(
                Duration::from_secs(5),
                storage.transaction(owner(), Lane::Claims, |unit| {
                    unit.create(config("lane-progress".into())).map(|_| ())
                }),
            )
            .await
            .expect("claim lane was held")
            .unwrap();
            let count: i64 = conn
                .query_row(
                    "SELECT count(*) FROM project_config WHERE key = 'lane-progress'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);
            assert!(!storage.failure_state().claims_suppressed());
            storage.optimize_database(owner()).await.unwrap();
            assert_eq!(stats_tables(&conn), 2);
            storage.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_closed_or_failed_writer_runs_no_optimization() {
        for closed in [false, true] {
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            populate(&storage).await;
            let expected = if closed {
                storage.close().await.unwrap();
                "SQLite writer is closed"
            } else {
                storage
                    .failure_state()
                    .latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt);
                "storage_unavailable"
            };
            assert_eq!(
                storage
                    .optimize_database(owner())
                    .await
                    .unwrap_err()
                    .to_string(),
                expected
            );
            assert_eq!(stats_tables(&raw(&data)), 0);
        }
    }

    #[tokio::test]
    async fn expired_maintenance_admission_runs_no_optimization() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let expire = Arc::new(AtomicBool::new(false));
        let armed = expire.clone();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                write_admission: Some(Arc::new(move |now, deadline| {
                    if armed.load(Ordering::Relaxed) {
                        assert_eq!(deadline, Some(now + Duration::from_secs(5)));
                        return Some(now - Duration::from_secs(1));
                    }
                    deadline
                })),
                ..Default::default()
            },
        )
        .unwrap();
        populate(&storage).await;
        expire.store(true, Ordering::Relaxed);
        let (result, not_started) =
            SqliteStorage::observe_not_started(storage.optimize_database(owner())).await;
        assert_eq!(result.unwrap_err().to_string(), "overloaded");
        assert!(not_started);
        assert_eq!(stats_tables(&raw(&data)), 0);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn dropping_an_admitted_pass_leaves_one_transaction_to_settle() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let (entered, started) = oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, held) = mpsc::channel();
        let held = Mutex::new(held);
        let transactions = Arc::new(AtomicUsize::new(0));
        let seen = transactions.clone();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                write_completion_probe: Some(Arc::new(move |tx| {
                    // Hold the second transaction after the SQL and before its COMMIT.
                    if seen.fetch_add(1, Ordering::Relaxed) == 1 {
                        assert_sample_free_stats(tx);
                        entered.lock().unwrap().take().unwrap().send(()).unwrap();
                        held.lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }
                })),
                ..Default::default()
            },
        )
        .unwrap();
        populate(&storage).await;
        let mut pass = Box::pin(storage.optimize_database(owner()));
        tokio::select! {
            result = &mut pass => panic!("pass finished before the hold: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), started) => {
                result.expect("writer did not reach the hold").unwrap();
            }
        }
        assert_eq!(stats_tables(&raw(&data)), 0);
        drop(pass);
        release.send(()).unwrap();
        storage.close().await.unwrap();
        assert_eq!(transactions.load(Ordering::Relaxed), 2);
        assert_sample_free_stats(&raw(&data));
    }
}
