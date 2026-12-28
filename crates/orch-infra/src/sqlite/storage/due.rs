//! Stored maintenance due times (R43), one row of `daemon_config` per
//! daemon-wide job, or per project for a job over one project's rows. The
//! daemon does not build this adapter.
//!
//! No diagnostic view shows the rows (R74). Lease
//! expiry keeps its due time in `maintenance_jobs`, not here.
use super::daemon::Evidence;
use super::*;
use rusqlite::{OptionalExtension, Transaction, params};
use std::{collections::BTreeMap, sync::OnceLock};

/// The bytes of the longest canonical value, `i64::MIN` in decimal.
const VALUE_BYTES: i64 = 20;

/// A job whose due time this adapter keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DueJob {
    ExpireRequestKeys,
    PerformIntents,
    /// The caller's project queue, or the daemon-wide queue for an empty project.
    ExpireAttention,
    /// `db.optimize`, which covers the whole database: one row, whatever the
    /// caller's project.
    OptimizeDb,
    /// `wal.checkpoint`, one row for the database.
    CheckpointWal,
    /// `context.expire` of the caller's project.
    ExpireContext,
    /// `messages.expire` of the caller's project.
    ExpireMessages,
    /// `attention.evaluate` as the daemon of the caller's project makes it,
    /// the daemon-wide disk floor included.
    EvaluateAttention,
    /// `events.prune` of the caller's project.
    PruneEvents,
    /// `blobs.sweep`, one row for the data directory.
    SweepBlobs,
}

impl DueJob {
    const ALL: [Self; 10] = [
        Self::ExpireRequestKeys,
        Self::PerformIntents,
        Self::ExpireAttention,
        Self::OptimizeDb,
        Self::CheckpointWal,
        Self::ExpireContext,
        Self::ExpireMessages,
        Self::EvaluateAttention,
        Self::PruneEvents,
        Self::SweepBlobs,
    ];

    fn key(self, project: &str) -> std::borrow::Cow<'static, str> {
        let of_project = |job: &'static str| {
            if project.is_empty() {
                job.into()
            } else {
                format!("{job}/project/{project}").into()
            }
        };
        match self {
            Self::ExpireRequestKeys => "maintenance/request_keys.expire".into(),
            Self::PerformIntents => "maintenance/intents.perform".into(),
            Self::ExpireAttention => of_project("maintenance/attention.expire"),
            Self::OptimizeDb => "maintenance/db.optimize".into(),
            Self::CheckpointWal => "maintenance/wal.checkpoint".into(),
            Self::ExpireContext => of_project("maintenance/context.expire"),
            Self::ExpireMessages => of_project("maintenance/messages.expire"),
            Self::EvaluateAttention => of_project("maintenance/attention.evaluate"),
            Self::PruneEvents => of_project("maintenance/events.prune"),
            Self::SweepBlobs => "maintenance/blobs.sweep".into(),
        }
    }
}

/// One stored row: the due time in UTC milliseconds and its revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Row {
    revision: i64,
    due_at: i64,
}

/// What one save found and what it leaves. They are equal when the time was
/// already stored.
#[derive(Debug, Clone, Copy)]
struct Change {
    before: Option<Row>,
    after: Row,
}

/// The read-back of one save after an unknown COMMIT.
struct DueEvidence {
    key: Arc<str>,
    change: Arc<OnceLock<Change>>,
}

#[async_trait]
impl Evidence for DueEvidence {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        let key = self.key.clone();
        let found = snapshot.call(move |view| read(view.tx, &key)).await?;
        // Only a unit that returned reaches COMMIT, and it has staged this.
        let change = self
            .change
            .get()
            .ok_or_else(|| backend("no staged maintenance due time"))?;
        // The predecessor first: an equal save wrote nothing, so the row it
        // left unchanged is no proof of a commit.
        if found == change.before {
            Ok(false)
        } else if found == Some(change.after) {
            Ok(true)
        } else {
            Err(backend("undecided maintenance due time"))
        }
    }
}

/// Due times bound to one storage and to the local owner
/// that composition supplies. Only [`SqliteStorage::due_times`] makes one, and
/// neither operation takes a caller.
#[derive(Clone)]
pub struct DueTimeStore {
    storage: SqliteStorage,
    caller: Caller,
}

impl SqliteStorage {
    /// `caller` must be an owner. Any other principal is refused here, before
    /// anything is admitted. Its project selects the attention queue and the
    /// rows of the jobs over one project.
    pub fn due_times(&self, caller: Caller) -> store::Result<DueTimeStore> {
        super::outbound::owner(&caller)?;
        Ok(DueTimeStore {
            storage: self.clone(),
            caller,
        })
    }
}

impl DueTimeStore {
    /// The stored due times from one committed snapshot. Only a job
    /// without a row is absent: damage in a selected row refuses the whole read.
    pub async fn load(&self) -> store::Result<BTreeMap<DueJob, i64>> {
        let project = self.caller.project.clone();
        self.storage
            .snapshot(self.caller.clone())
            .await?
            .call(move |view| {
                let mut due = BTreeMap::new();
                for job in DueJob::ALL {
                    if let Some(row) = read(view.tx, &job.key(&project))? {
                        due.insert(job, row.due_at);
                    }
                }
                Ok(due)
            })
            .await
    }

    /// Replace the due time of `job` in one settled Maintenance transaction. A
    /// first save stores revision 1 and another time, earlier or later,
    /// increments it. The time already stored changes nothing.
    ///
    /// An error does not prove that nothing was stored: load again, or save the
    /// same time again.
    pub async fn save(&self, job: DueJob, due_at: i64) -> store::Result<()> {
        let key: Arc<str> = Arc::from(job.key(&self.caller.project).as_ref());
        let write_key = key.clone();
        let change = Arc::new(OnceLock::new());
        let staged = change.clone();
        let (result, _) = self
            .storage
            .daemon_write(
                self.caller.clone(),
                store::Lane::Maintenance,
                Box::new(move |unit| {
                    // The writer runs a unit once, so nothing is staged twice.
                    let _ = staged.set(unit.replace_due(&write_key, due_at)?);
                    Ok(())
                }),
                Arc::new(DueEvidence { key, change }),
            )
            .await;
        result
    }
}

impl Unit<'_, '_> {
    /// Damage and an exhausted revision refuse the replacement and keep the row.
    fn replace_due(&mut self, key: &str, due_at: i64) -> store::Result<Change> {
        port(self.ensure_committable())?;
        let result = replace(self.tx, key, due_at);
        self.observed(result)
    }
}

fn replace(tx: &Transaction<'_>, key: &str, due_at: i64) -> Result<Change> {
    let before = read(tx, key)?;
    if let Some(row) = before
        && row.due_at == due_at
    {
        return Ok(Change { before, after: row });
    }
    let revision = match before {
        None => 1,
        Some(row) => row
            .revision
            .checked_add(1)
            .ok_or(SqliteError::Store(StoreError::CounterExhausted))?,
    };
    tx.execute(
        "INSERT INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, revision = excluded.revision",
        params![key, due_at.to_string(), revision],
    )?;
    Ok(Change {
        before,
        after: Row { revision, due_at },
    })
}

/// `None` only when the row is absent. Anything but a canonical decimal `i64`
/// at a positive revision is damage.
fn read(tx: &Transaction<'_>, key: &str) -> Result<Option<Row>> {
    let stored = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END, revision
               FROM daemon_config WHERE key = ?1",
            params![key, VALUE_BYTES],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    let Some((value, revision)) = stored else {
        return Ok(None);
    };
    value
        .and_then(|text| {
            let due_at = text.parse::<i64>().ok()?;
            (due_at.to_string() == text).then_some(Row { revision, due_at })
        })
        .filter(|row| row.revision >= 1)
        .map(Some)
        .ok_or_else(|| SqliteError::Store(backend("damaged maintenance due time")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::DataDir;
    use crate::sqlite::test_support::{self, CommitControl, CommitFault};
    use orch_core::store::Principal;
    use rusqlite::Connection;
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::sync::atomic::AtomicUsize;

    const KEYS: DueJob = DueJob::ExpireRequestKeys;
    const INTENTS: DueJob = DueJob::PerformIntents;
    const WAL: DueJob = DueJob::CheckpointWal;

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    struct Fixture {
        storage: SqliteStorage,
        control: CommitControl,
        due: DueTimeStore,
        data: Arc<DataDir>,
        _temp: tempfile::TempDir,
    }

    fn fixture_with(options: StorageOptions) -> Fixture {
        let (temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let (storage, control) = test_support::open(data.clone(), options).unwrap();
        let due = storage.due_times(owner()).unwrap();
        Fixture {
            storage,
            control,
            due,
            data,
            _temp: temp,
        }
    }

    fn fixture() -> Fixture {
        fixture_with(StorageOptions::default())
    }

    impl Fixture {
        /// A connection of the test's own, to damage rows and to see them.
        fn raw(&self) -> Connection {
            Connection::open(self.data.database_path()).unwrap()
        }

        fn put(&self, job: DueJob, value: &str, revision: i64) {
            self.raw()
                .execute(
                    "INSERT OR REPLACE INTO daemon_config(key, value, revision) VALUES(?1, ?2, ?3)",
                    params![job.key("p").as_ref(), value, revision],
                )
                .unwrap();
        }

        fn row(&self, job: DueJob) -> Option<(String, i64)> {
            self.raw()
                .query_row(
                    "SELECT value, revision FROM daemon_config WHERE key = ?1",
                    [job.key("p").as_ref()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .unwrap()
        }

        /// The stored bytes in hex and the revision. It also reads a value
        /// that is not text.
        fn encoded(&self, job: DueJob) -> (String, i64) {
            self.raw()
                .query_row(
                    "SELECT hex(value), revision FROM daemon_config WHERE key = ?1",
                    [job.key("p").as_ref()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap()
        }

        async fn close(self) {
            self.storage.close().await.unwrap();
        }
    }

    fn stored(value: &str, revision: i64) -> Option<(String, i64)> {
        Some((value.into(), revision))
    }

    #[tokio::test]
    async fn saves_keep_canonical_text_at_checked_revisions_and_leave_the_other_job() {
        let fixture = fixture();
        assert_eq!(fixture.due.load().await.unwrap(), BTreeMap::new());
        // Zero, an earlier time, the same time and both ends of the range.
        for (due_at, revision) in [
            (0, 1),
            (-1, 2),
            (-1, 2),
            (i64::MIN, 3),
            (i64::MAX, 4),
            (1_800_000_000_000, 5),
        ] {
            fixture.due.save(KEYS, due_at).await.unwrap();
            assert_eq!(
                fixture.row(KEYS),
                stored(&due_at.to_string(), revision),
                "{due_at}"
            );
            assert_eq!(
                fixture.due.load().await.unwrap(),
                BTreeMap::from([(KEYS, due_at)])
            );
            assert_eq!(fixture.row(INTENTS), None, "{due_at}");
        }
        fixture.due.save(INTENTS, 5).await.unwrap();
        assert_eq!(fixture.row(INTENTS), stored("5", 1));
        assert_eq!(fixture.row(KEYS), stored("1800000000000", 5));
        assert_eq!(
            fixture.due.load().await.unwrap(),
            BTreeMap::from([(KEYS, 1_800_000_000_000), (INTENTS, 5)])
        );
        fixture.close().await;
    }

    /// The mapped answer to a stored value that cannot be converted. A refused
    /// admission or an expired snapshot answers differently.
    const UNCONVERTED: &str = "SQLite storage operation failed";

    /// The attempts that one storage operation gets while it is refused.
    const ADMISSION_ATTEMPTS: usize = 5;

    /// The storage answers `overloaded` to a call that it did not admit in time,
    /// as it may on a busy host. Ask again, up to [`ADMISSION_ATTEMPTS`] times.
    /// Every other outcome is returned at once, and `overloaded` to the last
    /// attempt fails the test, also where any error would satisfy the caller.
    async fn admitted<T, F>(
        what: impl std::fmt::Debug,
        operation: impl Fn() -> F,
    ) -> store::Result<T>
    where
        F: Future<Output = store::Result<T>>,
    {
        for _ in 0..ADMISSION_ATTEMPTS {
            match operation().await {
                Err(StoreError::Backend(error)) if error.to_string() == "overloaded" => {}
                outcome => return outcome,
            }
        }
        panic!("{what:?}: overloaded in all {ADMISSION_ATTEMPTS} attempts");
    }

    #[tokio::test]
    async fn a_damaged_row_is_refused_and_never_overwritten() {
        let fixture = fixture();
        let long = "1".repeat(1 << 20);
        let damaged = [
            ("", 1),
            ("x", 1),
            ("+5", 1),
            ("05", 1),
            ("-0", 1),
            (" 5", 1),
            ("5.0", 1),
            ("9223372036854775808", 1),
            ("-9223372036854775809", 1),
            (long.as_str(), 1),
            ("5", 0),
            ("5", -1),
        ];
        for (job, other) in [(KEYS, INTENTS), (INTENTS, KEYS), (WAL, KEYS)] {
            fixture.put(other, "7", 3);
            for (value, revision) in damaged {
                fixture.put(job, value, revision);
                let label = (job, &value[..value.len().min(24)], revision);
                let loaded = admitted(label, || fixture.due.load()).await;
                let error = loaded.unwrap_err().to_string();
                assert!(
                    error.contains("damaged maintenance due time"),
                    "{label:?}: {error}"
                );
                // Also the time that the damaged row seems to hold already.
                for due_at in [5, 6] {
                    let saved = admitted((label, due_at), || fixture.due.save(job, due_at)).await;
                    let error = saved.unwrap_err();
                    assert!(
                        error.to_string().contains("damaged maintenance due time"),
                        "{label:?}: {error}"
                    );
                }
                assert_eq!(fixture.row(job), stored(value, revision), "{label:?}");
                assert_eq!(fixture.row(other), stored("7", 3), "{label:?}");
            }
            // Text that is not UTF-8 cannot be read, which is not absence.
            fixture
                .raw()
                .execute(
                    "UPDATE daemon_config SET value = CAST(x'35ff' AS TEXT) WHERE key = ?1",
                    [job.key("p").as_ref()],
                )
                .unwrap();
            // The revision is still that of the last case above.
            let unreadable = ("35FF".to_owned(), -1);
            assert_eq!(fixture.encoded(job), unreadable, "{job:?}");
            let loaded = admitted(job, || fixture.due.load()).await;
            assert!(
                matches!(&loaded, Err(StoreError::Backend(error)) if error.to_string() == UNCONVERTED),
                "load of {job:?}: {loaded:?}"
            );
            let saved = admitted(job, || fixture.due.save(job, 5)).await;
            assert!(
                matches!(&saved, Err(StoreError::Backend(error)) if error.to_string() == UNCONVERTED),
                "save of {job:?}: {saved:?}"
            );
            assert_eq!(fixture.encoded(job), unreadable, "refused {job:?}");
            // Damage in one row does not refuse a save of the other.
            admitted(other, || fixture.due.save(other, 8))
                .await
                .unwrap();
            assert_eq!(fixture.row(other), stored("8", 4));
            assert_eq!(fixture.encoded(job), unreadable, "after the other save");
            fixture
                .raw()
                .execute(
                    "DELETE FROM daemon_config WHERE key = ?1",
                    [job.key("p").as_ref()],
                )
                .unwrap();
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn an_exhausted_revision_keeps_its_time_and_refuses_another() {
        let fixture = fixture();
        fixture.put(KEYS, "5", i64::MAX);
        assert_eq!(
            fixture.due.load().await.unwrap(),
            BTreeMap::from([(KEYS, 5)])
        );
        fixture.due.save(KEYS, 5).await.unwrap();
        assert!(matches!(
            fixture.due.save(KEYS, 6).await,
            Err(StoreError::CounterExhausted)
        ));
        assert_eq!(fixture.row(KEYS), stored("5", i64::MAX));
        fixture.close().await;
    }

    /// Every binding reads and writes the same row for each database-wide job.
    #[tokio::test]
    async fn checkpoint_and_optimize_each_have_one_daemon_wide_row() {
        let fixture = fixture();
        let bound = |project: &str| {
            fixture
                .storage
                .due_times(Caller {
                    project: project.into(),
                    ..owner()
                })
                .unwrap()
        };
        let (daemon, project) = (bound(""), bound("p"));
        for (store, job, due_at) in [
            (&project, KEYS, 1),
            (&project, INTENTS, 2),
            (&project, DueJob::ExpireAttention, 3),
            (&daemon, DueJob::ExpireAttention, 4),
            (&project, DueJob::OptimizeDb, 5),
            (&daemon, DueJob::OptimizeDb, 6),
            (&bound("other"), DueJob::OptimizeDb, 7),
            (&project, WAL, i64::MIN),
            (&daemon, WAL, -1),
            (&bound("other"), WAL, -1),
        ] {
            store.save(job, due_at).await.unwrap();
        }
        let rows = || {
            fixture
                .raw()
                .prepare("SELECT key, value, revision FROM daemon_config WHERE key LIKE 'maintenance/%' ORDER BY key")
                .unwrap()
                .query_map([], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<(String, String, i64)>>>()
                .unwrap()
        };
        let row = |key: &str, value: &str, revision| (key.to_owned(), value.to_owned(), revision);
        let mut expected = [
            row("maintenance/attention.expire", "4", 1),
            row("maintenance/attention.expire/project/p", "3", 1),
            row("maintenance/db.optimize", "7", 3),
            row("maintenance/intents.perform", "2", 1),
            row("maintenance/request_keys.expire", "1", 1),
            row("maintenance/wal.checkpoint", "-1", 2),
        ];
        assert_eq!(rows(), expected);
        for (store, attention) in [(&project, 3), (&daemon, 4)] {
            let loaded = store.load().await.unwrap();
            assert_eq!(loaded[&DueJob::OptimizeDb], 7);
            assert_eq!(loaded[&WAL], -1);
            assert_eq!(loaded[&DueJob::ExpireAttention], attention);
        }
        // A save of another job leaves the optimize row.
        project.save(KEYS, 8).await.unwrap();
        expected[4] = row("maintenance/request_keys.expire", "8", 2);
        assert_eq!(rows(), expected);
        fixture.close().await;
    }

    /// Context expiry, message expiry and attention evaluation each have their
    /// own row for each project, and one for an empty project.
    #[tokio::test]
    async fn expiry_and_evaluation_due_times_are_kept_per_job_and_project() {
        let fixture = fixture();
        let bound = |project: &str| {
            fixture
                .storage
                .due_times(Caller {
                    project: project.into(),
                    ..owner()
                })
                .expect("the due times of an owner")
        };
        let jobs = [
            (DueJob::ExpireContext, "maintenance/context.expire"),
            (DueJob::ExpireMessages, "maintenance/messages.expire"),
            (DueJob::EvaluateAttention, "maintenance/attention.evaluate"),
        ];
        let mut expected = Vec::new();
        for (n, project) in ["p", "other", ""].into_iter().enumerate() {
            for (m, &(job, base)) in jobs.iter().enumerate() {
                let due_at = (10 * n + m) as i64;
                bound(project)
                    .save(job, due_at)
                    .await
                    .expect("a saved due time");
                let key = if project.is_empty() {
                    base.to_owned()
                } else {
                    format!("{base}/project/{project}")
                };
                expected.push((key, due_at.to_string(), 1));
            }
        }
        expected.sort();
        let rows = fixture
            .raw()
            .prepare("SELECT key, value, revision FROM daemon_config WHERE key LIKE 'maintenance/%' ORDER BY key")
            .expect("a query over the invented database")
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .expect("rows of the query")
            .collect::<rusqlite::Result<Vec<(String, String, i64)>>>()
            .expect("readable rows");
        assert_eq!(rows, expected);
        for (n, project) in ["p", "other", ""].into_iter().enumerate() {
            let loaded = bound(project).load().await.expect("the saved due times");
            let own = jobs
                .iter()
                .enumerate()
                .map(|(m, &(job, _))| (job, (10 * n + m) as i64))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(loaded, own, "{project:?}");
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn prune_and_sweep_deadlines_reopen_with_independent_scopes() {
        let (temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let bind = |storage: &SqliteStorage, project: &str| {
            storage
                .due_times(Caller {
                    project: project.into(),
                    ..owner()
                })
                .expect("the due times of an owner")
        };

        let (storage, _) =
            test_support::open(data.clone(), StorageOptions::default()).expect("open storage");
        for (project, job, due_at) in [
            ("p", DueJob::PruneEvents, 10),
            ("other", DueJob::PruneEvents, 30),
            ("p", DueJob::SweepBlobs, 5),
            ("other", DueJob::SweepBlobs, 20),
        ] {
            bind(&storage, project)
                .save(job, due_at)
                .await
                .expect("save one deadline");
        }
        storage.close().await.expect("close the first storage");
        drop(storage);

        let (storage, _) = test_support::open(data, StorageOptions::default()).expect("reopen");
        for (project, prune) in [("p", Some(10)), ("other", Some(30)), ("new", None)] {
            let mut expected = BTreeMap::from([(DueJob::SweepBlobs, 20)]);
            if let Some(prune) = prune {
                expected.insert(DueJob::PruneEvents, prune);
            }
            assert_eq!(
                bind(&storage, project)
                    .load()
                    .await
                    .expect("load deadlines"),
                expected,
                "{project}"
            );
        }
        storage.close().await.expect("close the reopened storage");
        drop(storage);
        drop(temp);
    }

    #[tokio::test]
    async fn only_an_owner_gets_the_due_times() {
        let fixture = fixture();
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
                project: "p".into(),
                principal,
            };
            assert!(matches!(
                fixture.storage.due_times(caller),
                Err(StoreError::Unrepresentable)
            ));
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn both_rows_are_read_from_one_committed_snapshot() {
        let (entered, first_read) = oneshot::channel();
        let (release, resume) = mpsc::channel();
        let pause = Mutex::new(Some((entered, resume)));
        let fixture = fixture_with(StorageOptions {
            read_connections: 1,
            unbounded_read_admission: true,
            reader_setup: Some(Box::new(move |connection| {
                let mut pause = pause.lock().unwrap().take();
                connection
                    .trace_v2(
                        TraceEventCodes::SQLITE_TRACE_STMT,
                        Some(move |event: TraceEvent<'_>| {
                            let TraceEvent::Stmt(_, sql) = event else {
                                return;
                            };
                            if sql.starts_with("SELECT CASE WHEN octet_length(value)")
                                && let Some((entered, resume)) = pause.take()
                                && entered.send(()).is_ok()
                            {
                                let _ = resume.recv_timeout(TEST_WAIT);
                            }
                        }),
                    )
                    .unwrap();
            })),
            ..Default::default()
        });
        fixture.due.save(KEYS, 1).await.unwrap();
        fixture.due.save(INTENTS, 2).await.unwrap();

        let mut load = Box::pin(fixture.due.load());
        await_test_result(&fixture.storage, "the first row read", async {
            tokio::select! {
                entered = first_read => entered.unwrap(),
                loaded = &mut load => panic!("load ended without a pause: {loaded:?}"),
            }
        })
        .await;
        fixture.due.save(KEYS, 10).await.unwrap();
        fixture.due.save(INTENTS, 20).await.unwrap();
        release.send(()).unwrap();

        let loaded = await_test_result(&fixture.storage, "the paused load", load)
            .await
            .unwrap();
        assert_eq!(loaded, BTreeMap::from([(KEYS, 1), (INTENTS, 2)]));
        assert_eq!(
            fixture.due.load().await.unwrap(),
            BTreeMap::from([(KEYS, 10), (INTENTS, 20)])
        );
        fixture.close().await;
    }

    /// Each predecessor, with a hidden COMMIT and a hidden ROLLBACK. An equal
    /// save wrote nothing, so neither is reported as a commit of it.
    #[tokio::test]
    async fn an_unknown_commit_is_settled_from_the_predecessor_and_successor() {
        use CommitFault::{CommittedUnknown, RolledBackUnknown};
        for (before, saved, fault, succeeds, after) in [
            (None, 7, CommittedUnknown, true, stored("7", 1)),
            (None, 7, RolledBackUnknown, false, None),
            (Some(7), 8, CommittedUnknown, true, stored("8", 2)),
            (Some(7), 6, CommittedUnknown, true, stored("6", 2)),
            (Some(7), 8, RolledBackUnknown, false, stored("7", 1)),
            (Some(7), 7, CommittedUnknown, false, stored("7", 1)),
            (Some(7), 7, RolledBackUnknown, false, stored("7", 1)),
        ] {
            let label = (before, saved, fault);
            let fixture = fixture();
            if let Some(before) = before {
                fixture.due.save(KEYS, before).await.unwrap();
            }
            fixture.control.arm(fault).unwrap();
            let result = await_test_result(
                &fixture.storage,
                "the reconciled save",
                fixture.due.save(KEYS, saved),
            )
            .await;
            match result {
                Ok(()) => assert!(succeeds, "{label:?}"),
                Err(error) => {
                    assert!(!succeeds, "{label:?}: {error}");
                    assert!(
                        error.to_string().contains("daemon write did not commit"),
                        "{label:?}: {error}"
                    );
                }
            }
            // The COMMIT of the save consumed the fault.
            fixture.control.arm(fault).expect("the fault was consumed");
            assert_eq!(fixture.row(KEYS), after, "{label:?}");
            assert_eq!(fixture.row(INTENTS), None, "{label:?}");
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn a_rolled_back_save_keeps_the_stored_row() {
        let fixture = fixture();
        // After each statement has run, so that there is a write to undo.
        fixture
            .raw()
            .execute_batch(
                "CREATE TRIGGER refuse_insert AFTER INSERT ON daemon_config
                   BEGIN SELECT RAISE(ABORT, 'synthetic rollback'); END;
                 CREATE TRIGGER refuse_update AFTER UPDATE ON daemon_config
                   BEGIN SELECT RAISE(ABORT, 'synthetic rollback'); END;",
            )
            .unwrap();
        assert!(fixture.due.save(KEYS, 7).await.is_err());
        assert_eq!(fixture.row(KEYS), None);
        fixture
            .raw()
            .execute_batch("DROP TRIGGER refuse_insert")
            .unwrap();
        fixture.due.save(KEYS, 7).await.unwrap();
        // The insert trigger is gone, and a replacement is an update.
        assert!(fixture.due.save(KEYS, 8).await.is_err());
        assert_eq!(fixture.row(KEYS), stored("7", 1));
        fixture
            .raw()
            .execute_batch("DROP TRIGGER refuse_update")
            .unwrap();
        fixture.due.save(KEYS, 8).await.unwrap();
        assert_eq!(fixture.row(KEYS), stored("8", 2));
        fixture.close().await;
    }

    /// After an unknown COMMIT, a row that is neither the predecessor nor the
    /// successor settles nothing: the save waits until the storage stops.
    #[tokio::test]
    async fn another_or_an_unreadable_row_leaves_the_save_undecided() {
        for found in ["999", "damaged"] {
            let mut once = true;
            let asks = Arc::new(AtomicUsize::new(0));
            let asked = asks.clone();
            let fixture = fixture_with(StorageOptions {
                writer_commit_probe: Some(Box::new(move |tx| {
                    if !std::mem::take(&mut once) {
                        return None;
                    }
                    tx.execute_batch("COMMIT").unwrap();
                    tx.execute(
                        "UPDATE daemon_config SET value = ?1 WHERE key = ?2",
                        [found, KEYS.key("p").as_ref()],
                    )
                    .unwrap();
                    Some(Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                        None,
                    )))
                })),
                daemon_ask_probe: Some(Arc::new(move || {
                    asked.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            });
            let due = fixture.due.clone();
            let save = tokio::spawn(async move { due.save(KEYS, 7).await });
            await_test_result(&fixture.storage, "a second ask", async {
                while asks.load(Ordering::SeqCst) < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(!save.is_finished(), "{found}");
            fixture.storage.close().await.unwrap();
            let result = tokio::time::timeout(TEST_WAIT, save)
                .await
                .expect("the stop ends the wait")
                .unwrap();
            assert!(result.is_err(), "{found}");
            assert_eq!(fixture.row(KEYS), stored(found, 1), "{found}");
        }
    }
}
