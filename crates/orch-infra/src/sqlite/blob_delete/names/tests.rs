use super::*;
use crate::blob::BlobReferences;
use crate::sqlite::{ConnectionRole, Synchronous, migrations, open_connection, test_data};

#[derive(Clone, Default)]
struct Warnings(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        #[derive(Default)]
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(&mut self.0, "{}={value:?} ", field.name())
                    .expect("format the observed warning");
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0
            .lock()
            .expect("record the observed warning")
            .push(fields.0);
    }
}

fn fixture() -> (tempfile::TempDir, crate::data_dir::DataDir) {
    let (root, data) = test_data();
    prepare(&data);
    (root, data)
}

/// `fixture` on tmpfs, a filesystem the data directory supports, for a walk
/// that makes a synced COMMIT for each of more than `WINDOW` rows: on disk those
/// syncs are most of its time. Without `/dev/shm` it is `fixture`.
fn memory_fixture() -> (tempfile::TempDir, crate::data_dir::DataDir) {
    use crate::data_dir::{DataDir, Holder, LockKind};

    let Ok(root) = tempfile::tempdir_in("/dev/shm") else {
        return fixture();
    };
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .expect("lock the invented store in memory");
    prepare(&data);
    (root, data)
}

fn prepare(data: &crate::data_dir::DataDir) {
    let mut db = open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open an invented store");
    migrations::migrate(data, &mut db).expect("migrate the invented store");
    db.execute(
        "INSERT INTO projects VALUES ('p','p','owner','active',0,1),
                                     ('q','q','other','active',0,1)",
        [],
    )
    .expect("create two invented projects");
}

fn insert(db: &rusqlite::Connection, project: &str, id: i64) {
    let hash = BlobHash::of(&id.to_be_bytes()).to_string();
    db.execute(
        "INSERT INTO blobs(rowid,project_id,sha256,size,storage_location,created_at)
         VALUES (?1,?2,?3,1,'disk',0)",
        params![id, project, hash],
    )
    .expect("seed a synthetic rowid");
}

fn register(db: &rusqlite::Connection, project: &str, bytes: &[u8]) -> i64 {
    let hash = BlobHash::of(bytes);
    BlobReferences::register_published(db, project, &hash, bytes.len() as i64, 0)
        .expect("register with SQLite-assigned rowid");
    db.last_insert_rowid()
}

fn next(db: &mut rusqlite::Connection, round: Option<Round>) -> Pick {
    let tx = db.transaction().expect("pin an invented snapshot");
    pick(&tx, "p", round, 1).expect("pick within the snapshot")
}

fn one(db: &mut rusqlite::Connection, round: Option<Round>) -> Round {
    let Pick::Window {
        through,
        candidates,
    } = next(db, round)
    else {
        panic!("expected one bounded window");
    };
    assert_eq!(candidates.len(), 1);
    Round {
        through,
        after: candidates[0].id,
    }
}

#[test]
fn a_round_is_fixed_at_its_start() {
    let (_root, data) = fixture();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented store");
    let db = connection.for_migration();
    for id in 1..=3 {
        insert(db, "p", id);
    }
    let mut round = None;
    for (id, bytes) in [(1, b"a"), (2, b"b"), (3, b"c")] {
        let picked = one(db, round);
        assert_eq!(
            picked,
            Round {
                through: 3,
                after: id
            }
        );
        round = Some(picked);
        assert_eq!(register(db, "p", bytes), 3 + id);
    }
    assert!(matches!(next(db, round), Pick::End));
    assert_eq!(
        one(db, None),
        Round {
            through: 6,
            after: 1
        }
    );
}

#[test]
fn the_ceiling_defers_initial_picks_for_every_project() {
    for project in ["p", "q"] {
        let (_root, data) = fixture();
        let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented store");
        let db = connection.for_migration();
        insert(db, "p", 1);
        insert(db, project, i64::MAX);
        let warnings = Warnings::default();
        tracing::subscriber::with_default(warnings.clone(), || {
            assert!(matches!(next(db, None), Pick::Ceiling));
            assert!(matches!(next(db, None), Pick::Ceiling));
        });
        let warnings = warnings.0.lock().expect("read the ceiling warnings");
        assert_eq!(warnings.len(), 2, "one warning per deferred round");
        assert!(
            warnings.iter().all(
                |warning| warning.contains("SQLite rowid ceiling") && warning.contains("blobs")
            ),
            "{warnings:?}"
        );
        db.execute("DELETE FROM blobs WHERE rowid=?1", [i64::MAX])
            .expect("clear the synthetic ceiling row");
        assert_eq!(
            one(db, None),
            Round {
                through: 1,
                after: 1
            }
        );
    }
}

#[test]
fn a_round_already_started_checks_the_ceiling_on_its_next_pick() {
    let (_root, data) = fixture();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented store");
    let db = connection.for_migration();
    insert(db, "p", 1);
    insert(db, "p", i64::MAX - 1);
    let first = one(db, None);
    assert_eq!(
        first,
        Round {
            through: i64::MAX - 1,
            after: 1
        }
    );
    assert_eq!(register(db, "q", b"ceiling"), i64::MAX);
    let inserted = register(db, "p", b"automatic lower row");
    assert!(inserted > 1 && inserted < first.through, "{inserted}");
    assert!(matches!(next(db, Some(first)), Pick::Ceiling));
    assert!(matches!(next(db, None), Pick::Ceiling));
    db.execute("DELETE FROM blobs WHERE rowid=?1", [i64::MAX])
        .expect("clear the synthetic ceiling row");
    let fresh = one(db, None);
    assert_eq!(fresh, first);
    assert_eq!(
        one(db, Some(fresh)),
        Round {
            through: fresh.through,
            after: inserted
        }
    );
}

#[test]
fn saturated_naming_ends_do_not_start_an_observation() {
    let (_root, data) = fixture();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented store");
    let db = connection.for_migration();
    let tx = db.transaction().expect("start a synthetic writer unit");
    tx.execute(
        "INSERT INTO runs(rowid,project_id,id,task_id,agent_id,status,revision)
         VALUES (?1,'q','run','task','agent','done',1)",
        [i64::MAX],
    )
    .expect("seed a run at the ceiling");
    assert!(Ends::sample(&tx).expect("sample runs").is_none());
    tx.execute("DELETE FROM runs WHERE rowid=?1", [i64::MAX])
        .expect("clear the run");

    tx.execute(
        "INSERT INTO task_attachments(rowid,project_id,task_id,name,sha256)
         VALUES (?1,'q','task','attachment','unused')",
        [i64::MAX],
    )
    .expect("seed an attachment at the ceiling");
    assert!(Ends::sample(&tx).expect("sample attachments").is_none());
    tx.execute("DELETE FROM task_attachments WHERE rowid=?1", [i64::MAX])
        .expect("clear the attachment");

    tx.execute(
        "INSERT INTO retry_queue(rowid,project_id,task_id,attempt,due_at)
         VALUES (?1,'q','task',1,0)",
        [i64::MAX],
    )
    .expect("seed a retry at the ceiling");
    assert!(Ends::sample(&tx).expect("sample retries").is_none());
    tx.execute("DELETE FROM retry_queue WHERE rowid=?1", [i64::MAX])
        .expect("clear the retry");

    let ends = Ends::sample(&tx)
        .expect("sample clear ends")
        .expect("admit the walk");
    assert!(
        ends.still_valid(&tx)
            .expect("check the same writer version")
    );
    let hash = BlobHash::of(b"candidate");
    let mut check = Check::new(ends, Arc::new(vec![Candidate { id: 1, hash }]))
        .expect("allocate a naming window");
    assert_eq!(check.named(&hash), None);
    check.read(&tx).expect("read the invented naming rows");
    assert_eq!(check.named(&hash), Some(false));
}

fn run_rows(db: &rusqlite::Connection, run: &str, count: i64, last_payload: &str) {
    db.execute(
        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
         VALUES ('p',?1,'task','agent','done',1)",
        [run],
    )
    .expect("register an invented run");
    db.execute(
        "INSERT INTO run_events
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?2)
         SELECT 'p',?1,i,0,'output',CASE WHEN i=?2 THEN ?3 ELSE '{}' END FROM n",
        params![run, count, last_payload],
    )
    .expect("append invented events");
}

#[test]
fn arrivals_ahead_of_every_expired_snapshot_do_not_prolong_the_walk() {
    let hash = BlobHash::of(b"late reference");
    let encoded = serde_json::json!(["orch.event.blob.v1", hash.to_string()]).to_string();
    for (rows_per_renewal, overload) in [(3, false), (12, true)] {
        let (_root, data) = fixture();
        let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented store");
        let db = connection.for_migration();
        run_rows(db, "z-old", 8, "{}");
        let ends = Ends::sample(db)
            .expect("sample row ends")
            .expect("start a naming walk");
        let mut check = Check::new(ends, Arc::new(vec![Candidate { id: 1, hash }]))
            .expect("allocate the naming window");
        check.late_allowance = 1;

        let warnings = Warnings::default();
        let _dispatch = tracing::subscriber::set_default(warnings.clone());
        let mut arrivals = 0;
        let mut finished = false;
        for sequence in 0..20 {
            if !overload || sequence < 8 {
                let prefix = match &check.position {
                    Position::Events(Events { run: Some(last) }) if last.id.as_str() >= "z-old" => {
                        "zz"
                    }
                    _ => "a",
                };
                let run = format!("{prefix}-late-{sequence:03}");
                if let Position::Events(Events { run: Some(last) }) = &check.position {
                    assert!(run > last.id, "the arrival is ahead of the cursor");
                }
                run_rows(db, &run, rows_per_renewal, &encoded);
                arrivals += 1;
            }
            let previous = check.old + check.late;
            check.expire_after = Some(previous + 8);
            let snapshot = db.transaction().expect("pin one naming snapshot");
            match check.read(&snapshot) {
                Ok(()) => {
                    finished = true;
                    break;
                }
                Err(SqliteError::SnapshotExpired) => {
                    assert_eq!(check.old + check.late, previous + 8);
                    assert_eq!(check.named(&hash), None);
                }
                Err(error) => panic!("naming observation failed: {error}"),
            }
        }
        assert!(finished, "the original walk completed");
        assert!(check.warned, "the walk crossed its late-work warning");
        let warnings = warnings.0.lock().expect("read the late-arrival warning");
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("new runs are delaying completion"));
        assert_eq!(check.old, 9, "one old run entry and eight rows");
        assert_eq!(
            check.late,
            arrivals * (rows_per_renewal as u64 + 1),
            "every step was counted once across renewals"
        );
        assert_eq!(check.named(&hash), Some(true));
    }
}

#[tokio::test]
async fn renewed_walk_commits_before_the_next_window_and_unlinks_afterward() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let now = GRACE_MS + 1;
    for arrivals_per_snapshot in [3, 12] {
        let (_root, data) = fixture();
        let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
        let orphan = disk.put(b"stable unnamed object").expect("publish orphan");
        let named = disk
            .put(b"object behind the first window")
            .expect("publish named bytes");
        let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open the invented writer");
        let db = connection.for_migration();
        assert_eq!(register(db, "p", b"stable unnamed object"), 1);
        assert_eq!(register(db, "p", b"object behind the first window"), 2);
        db.execute("UPDATE blobs SET unreferenced_since=1", [])
            .expect("seed aged rows");
        run_rows(db, "z-old", 8, "{}");

        let Pick::Window {
            through,
            candidates,
        } = next(db, None)
        else {
            panic!("the invented round has a first window");
        };
        let cursor = Round {
            through,
            after: candidates[0].id,
        };
        let candidates = Arc::new(candidates);
        let note = Note::new(Arc::clone(&candidates));
        let ends = Ends::sample(db)
            .expect("sample the fixed ends")
            .expect("start the walk");
        let mut check =
            Check::new(ends, Arc::clone(&candidates)).expect("allocate the first window");
        check.late_allowance = 1;
        let encoded = serde_json::json!(["orch.event.blob.v1", named.to_string()]).to_string();
        let mut count = 0;
        for tick in 0..20 {
            if arrivals_per_snapshot == 3 || tick < 8 {
                let prefix = match &check.position {
                    Position::Events(Events { run: Some(last) }) if last.id.as_str() >= "z-old" => {
                        "zz"
                    }
                    _ => "a",
                };
                let run = format!("{prefix}-arrival-{tick:02}");
                if let Position::Events(Events { run: Some(last) }) = &check.position {
                    assert!(run > last.id);
                }
                run_rows(db, &run, arrivals_per_snapshot, &encoded);
                count += 1;
            }
            check.expire_after = Some(check.old + check.late + 8);
            let read = db.transaction().expect("pin the synthetic snapshot");
            match check.read(&read) {
                Ok(()) => break,
                Err(SqliteError::SnapshotExpired) => {
                    assert_eq!(check.named(&orphan), None);
                    assert_eq!(
                        read.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))
                            .expect("inspect the pending rows"),
                        0
                    );
                    assert!(disk.get(&orphan).is_ok());
                }
                Err(error) => panic!("unexpected observation failure: {error}"),
            }
        }
        assert!(check.warned);
        assert_eq!(check.old, 9);
        assert_eq!(check.late, count * (arrivals_per_snapshot as u64 + 1));
        assert_eq!(check.named(&orphan), Some(false));
        let read = db.transaction().expect("pin completed observation");
        check
            .select_actions(&read, "p", 1)
            .expect("select first actions");
        drop(read);
        let page = db.transaction().expect("start the first acting page");
        assert!(matches!(
            retire_checked(
                &page,
                &DeletionExclusion::default(),
                &owner,
                (&candidates, 0),
                &check,
                &note,
                now
            )
            .expect("retire the first window"),
            CheckedPage::Page { retired: 1, end: 1 }
        ));
        page.commit().expect("commit the first window at FULL");
        assert!(disk.get(&orphan).is_ok());

        let Pick::Window {
            through: next_end,
            candidates,
        } = next(db, Some(cursor))
        else {
            panic!("the next window should follow the committed cursor");
        };
        assert_eq!(next_end, through);
        assert_eq!(candidates[0].hash, named);
        let candidates = Arc::new(candidates);
        let note = Note::new(Arc::clone(&candidates));
        let ends = Ends::sample(db)
            .expect("sample the next ends")
            .expect("start the next walk");
        let mut check =
            Check::new(ends, Arc::clone(&candidates)).expect("allocate the next window");
        let read = db.transaction().expect("pin the second naming observation");
        check
            .read(&read)
            .expect("read the late name in the next window");
        assert_eq!(check.named(&named), Some(true));
        check
            .select_actions(&read, "p", 1)
            .expect("select the next actions");
        drop(read);
        let page = db.transaction().expect("start the next acting page");
        assert!(matches!(
            retire_checked(
                &page,
                &DeletionExclusion::default(),
                &owner,
                (&candidates, 0),
                &check,
                &note,
                now
            )
            .expect("clear the named object's stale mark"),
            CheckedPage::Page { retired: 0, end: 1 }
        ));
        page.commit().expect("commit the second window at FULL");
        drop(connection);

        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("open invented storage");
        let end = storage
            .highest_pending_intent(owner.clone())
            .await
            .expect("read the pending bound")
            .expect("one retirement intent");
        assert_eq!(end, 1);
        loop {
            let page = storage
                .replay_pending_blob_page(owner.clone(), 0, end, now)
                .await
                .expect("replay production deletion");
            if !page.checking {
                assert_eq!(page.settled, 1);
                assert_eq!(page.next, None);
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            disk.get(&orphan),
            Err(crate::blob::BlobError::NotFound(_))
        ));
        assert_eq!(
            disk.get(&named).expect("keep the named bytes"),
            b"object behind the first window"
        );
        storage.close().await.expect("close invented storage");
    }
}

#[tokio::test]
async fn a_saturated_pick_keeps_the_pages_already_committed() {
    use crate::sqlite::{BlobRetirement, DeletionExclusion, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal, intents::IntentPayload};

    let (_root, data) = fixture();
    let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented store");
    db.execute(
        "INSERT INTO blobs(rowid,project_id,sha256,size,storage_location,created_at)
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4097)
         SELECT i,'p',printf('%064x',i),1,'disk',0 FROM n",
        [],
    )
    .expect("seed a full window and one later registration");
    insert(&db, "q", i64::MAX - 1);
    drop(db);

    let data = Arc::new(data);
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("start invented SQLite storage");
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let exclusion = DeletionExclusion::default();
    let page = |cursor: Option<String>| {
        let storage = &storage;
        let owner = owner.clone();
        let exclusion = exclusion.clone();
        async move {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let page = storage
                        .retire_blob_page(owner.clone(), exclusion.clone(), cursor.clone(), 1)
                        .await
                        .expect("retire a page of invented registrations");
                    if page != BlobRetirement::Checking {
                        return page;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the naming walk finished")
        }
    };
    let mut cursor = None;
    for _ in 0..(WINDOW / 128) {
        let BlobRetirement::Page {
            retired: 0,
            next: Some(next),
        } = page(cursor).await
        else {
            panic!("the first window should mark one page");
        };
        cursor = Some(next);
    }
    assert_eq!(
        cursor
            .as_deref()
            .and_then(|cursor| cursor.split_once('.'))
            .map(|(_, after)| after),
        Some("4096")
    );

    let disk = crate::blob::DiskBlobStore::open(data.root()).expect("open invented objects");
    let pending = disk
        .put(b"retained through saturation")
        .expect("publish an invented orphan");
    let caller = owner.clone();
    let writer = storage.blob_maintenance_writer();
    let id = writer
        .submit(Lane::Maintenance, None, move |tx| {
            assert_eq!(register(tx, "q", b"ceiling"), i64::MAX);
            let assigned = register(tx, "p", b"automatic row below the ceiling");
            assert!(assigned > 4097 && assigned < i64::MAX - 1);
            Ok(crate::sqlite::intents::Intents::new(tx, &caller)
                .add_intent(
                    &IntentPayload::BlobDelete {
                        hash: pending.to_string(),
                    },
                    1,
                )?
                .id)
        })
        .expect("admit the synthetic arrivals")
        .wait()
        .expect("commit the synthetic arrivals");
    assert_eq!(page(cursor).await, BlobRetirement::Restart);
    assert_eq!(page(None).await, BlobRetirement::Restart);
    let deletion = storage
        .replay_pending_blob_page(owner.clone(), 0, id, 1)
        .await
        .expect("observe pending deletions");
    assert!(deletion.incomplete);
    assert_eq!(deletion.scanned, 0);
    assert_eq!(
        disk.get(&pending).expect("the pending file stays"),
        b"retained through saturation"
    );

    let read = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("observe invented committed rows");
    let (stamped, later): (i64, Option<i64>) = read
        .query_row(
            "SELECT (SELECT count(*) FROM blobs WHERE project_id='p' AND unreferenced_since=1),
                (SELECT unreferenced_since FROM blobs WHERE rowid=4097)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("read the marks from the completed window");
    assert_eq!((stamped, later), (4096, None));
    drop(read);

    writer
        .submit(Lane::Maintenance, None, |tx| {
            tx.execute("DELETE FROM blobs WHERE rowid=?1", [i64::MAX])?;
            Ok(())
        })
        .expect("admit ceiling clearance")
        .wait()
        .expect("clear the synthetic ceiling");
    let BlobRetirement::Page {
        retired: 0,
        next: Some(next),
    } = page(None).await
    else {
        panic!("a fresh round should start after clearance");
    };
    assert_eq!(next.split_once('.').map(|(_, after)| after), Some("4096"));
    storage.close().await.expect("close the invented storage");
}

#[test]
fn a_late_run_row_never_hides_older_events() {
    let (_root, data) = fixture();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented store");
    let db = connection.for_migration();
    let hash = BlobHash::of(b"older event bytes");
    let encoded = serde_json::json!(["orch.event.blob.v1", hash.to_string()]).to_string();
    db.execute(
        "INSERT INTO run_events VALUES ('p','imported',1,0,'output',?1)",
        [&encoded],
    )
    .expect("put an invented event ahead of its run record");
    let ends = Ends::sample(db)
        .expect("sample ends")
        .expect("begin the naming walk");
    db.execute(
        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
         VALUES ('p','imported','task','agent','done',1)",
        [],
    )
    .expect("add the late run row");
    let mut check =
        Check::new(ends, Arc::new(vec![Candidate { id: 1, hash }])).expect("allocate a check");
    let snapshot = db.transaction().expect("pin an invented snapshot");
    check
        .read(&snapshot)
        .expect("walk the event and the late run row");
    assert_eq!((check.old, check.late), (0, 2));
    assert_eq!(check.named(&hash), Some(true));
}

#[test]
fn a_foreign_commit_voids_a_complete_naming_observation() {
    let (_root, data) = fixture();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented writer");
    let db = connection.for_migration();
    let ends = Ends::sample(db)
        .expect("sample ends")
        .expect("begin the naming walk");
    let hash = BlobHash::of(b"an invented orphan");
    let mut check =
        Check::new(ends, Arc::new(vec![Candidate { id: 1, hash }])).expect("allocate a check");
    {
        let tx = db.transaction().expect("pin an observation");
        check.read(&tx).expect("observe the unnamed hash");
    }
    assert_eq!(check.named(&hash), Some(false));

    let bystander = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open a second connection to the invented store");
    bystander
        .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
            row.get::<_, i64>(0)
        })
        .expect("checkpoint the invented WAL");
    {
        let tx = db.transaction().expect("take an acting snapshot");
        assert!(check.still_valid(&tx).expect("compare the writer version"));
    }
    insert(&bystander, "q", 1);
    let tx = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .expect("take another acting reservation");
    assert!(!check.still_valid(&tx).expect("compare the foreign commit"));
}

#[tokio::test]
async fn a_reused_row_id_is_a_new_registration() {
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{DeletionExclusion, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};
    for replacement in [b"same object".as_slice(), b"another object".as_slice()] {
        let (_root, data) = fixture();
        let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented writer");
        assert_eq!(register(&db, "p", b"lower row"), 1);
        assert_eq!(register(&db, "p", b"same object"), 2);
        assert_eq!(
            db.query_row("SELECT sqlite_version()", [], |row| row.get::<_, String>(0))
                .expect("read the linked SQLite version"),
            "3.54.1"
        );
        drop(db);

        let data = Arc::new(data);
        let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("start invented SQLite storage");
        let candidates = Arc::new(vec![Candidate {
            id: 2,
            hash: BlobHash::of(b"same object"),
        }]);
        let note = Arc::new(Note::new(Arc::clone(&candidates)));
        let writer = storage.blob_maintenance_writer();
        let ends = writer
            .begin_blob_names(Some(Arc::clone(&note)))
            .expect("admit start")
            .wait()
            .expect("settle start")
            .expect("unsaturated ends");
        let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open an invented reader");
        let read = reader.transaction().expect("pin the old row");
        let mut check =
            Check::new(ends, Arc::clone(&candidates)).expect("allocate the observation");
        check.read(&read).expect("observe the old name set");
        check
            .select_actions(&read, "p", 1)
            .expect("select the old row for marking");
        assert!(check.acts(0));
        drop(read);

        assert!(!note.noted(0));
        let mute_delete = Arc::clone(&note);
        let assigned = writer
            .submit(Lane::Maintenance, None, move |tx| {
                {
                    let _muted = mute_delete.mute();
                    tx.execute("DELETE FROM blobs WHERE rowid=2", [])?;
                }
                assert!(
                    !mute_delete.noted(0),
                    "the direct delete cannot satisfy this witness"
                );
                Ok(register(tx, "p", replacement))
            })
            .expect("admit reused registration")
            .wait()
            .expect("commit the reused registration");
        assert_eq!(assigned, 2);
        assert!(note.noted(0), "the insert alone must note the reused rowid");
        let owner = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let result = writer
            .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
                retire_checked(
                    tx,
                    &DeletionExclusion::default(),
                    &owner,
                    (&candidates, 0),
                    &check,
                    &note,
                    GRACE_MS + 1,
                )
            })
            .expect("admit the stale acting page")
            .wait()
            .expect("settle the acting page");
        assert!(matches!(result, CheckedPage::Page { retired: 0, end: 1 }));
        let (hash, mark): (String, Option<i64>) = reader
            .query_row(
                "SELECT sha256,unreferenced_since FROM blobs WHERE rowid=2",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("read the replacement row");
        assert_eq!((hash, mark), (BlobHash::of(replacement).to_string(), None));
        storage
            .close()
            .await
            .expect("close invented SQLite storage");
    }
}

#[tokio::test]
async fn a_name_added_and_pruned_before_the_turn_delays_the_grace() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{BlobRetirement, DeletionExclusion, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let (_root, data) = fixture();
    let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
    let hash = disk
        .put(b"transient attachment")
        .expect("publish invented bytes");
    let data = Arc::new(data);
    let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented writer");
    let id = register(&db, "p", b"transient attachment");
    drop(db);
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("start invented storage");
    let writer = storage.blob_maintenance_writer();
    let candidates = Arc::new(vec![Candidate { id, hash }]);
    let note = Arc::new(Note::new(Arc::clone(&candidates)));
    let ends = writer
        .begin_blob_names(Some(Arc::clone(&note)))
        .expect("start observation")
        .wait()
        .expect("sample naming ends")
        .expect("ends below ceiling");
    let mut check = Check::new(ends, Arc::clone(&candidates)).expect("allocate observation");
    let mut db = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open invented reader");
    let read = db.transaction().expect("pin the naming snapshot");
    check.read(&read).expect("observe the unnamed hash");
    check.select_actions(&read, "p", 1).expect("select a mark");
    drop(read);
    assert!(check.acts(0));
    writer
        .submit(Lane::Maintenance, None, move |tx| {
            BlobReferences::register_published(
                tx,
                "p",
                &hash,
                b"transient attachment".len() as i64,
                1,
            )
            .expect("touch the registration");
            tx.execute(
                "INSERT INTO task_attachments VALUES('p','task','temporary',?1)",
                [hash.to_string()],
            )?;
            tx.execute(
                "DELETE FROM task_attachments WHERE project_id='p' AND task_id='task'",
                [],
            )?;
            Ok(())
        })
        .expect("admit the short-lived name")
        .wait()
        .expect("commit the short-lived name");

    let caller = owner.clone();
    let retired = writer
        .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
            retire_checked(
                tx,
                &DeletionExclusion::default(),
                &caller,
                (&candidates, 0),
                &check,
                &note,
                GRACE_MS + 1,
            )
        })
        .expect("admit the checked retirement")
        .wait()
        .expect("settle the checked retirement");
    assert!(matches!(retired, CheckedPage::Page { retired: 0, end: 1 }));
    let current_mark = || {
        db.query_row(
            "SELECT unreferenced_since FROM blobs WHERE rowid=?1",
            [id],
            |r| r.get::<_, Option<i64>>(0),
        )
        .expect("read the persisted mark")
    };
    assert_eq!(
        current_mark(),
        None,
        "the vanished name requires a fresh round"
    );

    for (now, retired) in [(2, 0), (GRACE_MS + 1, 0), (GRACE_MS + 2, 1)] {
        loop {
            match storage
                .retire_blob_page(owner.clone(), DeletionExclusion::default(), None, now)
                .await
                .expect("retire from a fresh round")
            {
                BlobRetirement::Checking => tokio::task::yield_now().await,
                BlobRetirement::Page {
                    retired: found,
                    next: None,
                } => {
                    assert_eq!(found, retired);
                    break;
                }
                other => panic!("unexpected result: {other:?}"),
            }
        }
        assert!(disk.get(&hash).is_ok());
        if retired == 0 {
            assert_eq!(current_mark(), Some(2));
        }
    }
    let through = storage
        .highest_pending_intent(owner.clone())
        .await
        .expect("read pending bound")
        .expect("one committed retirement");
    loop {
        let page = storage
            .replay_pending_blob_page(owner.clone(), 0, through, GRACE_MS + 2)
            .await
            .expect("replay a covered deletion");
        if !page.checking {
            assert_eq!(page.settled, 1);
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        disk.get(&hash),
        Err(crate::blob::BlobError::NotFound(_))
    ));
    storage.close().await.expect("close invented storage");
}

#[test]
fn the_window_has_one_size_for_every_store() {
    let (_root, data) = fixture();
    let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented writer");
    let db = connection.for_migration();
    let high = 1_i64 << 40;
    insert(db, "p", high);
    let Pick::Window { candidates, .. } = next(db, None) else {
        panic!("the high rowid is in the first window");
    };
    assert_eq!(candidates[0].id, high);
    let candidates = Arc::new(candidates);
    let note = Note::new(Arc::clone(&candidates));
    let capacity = candidates.capacity();
    db.execute(
        "INSERT INTO blobs(rowid,project_id,sha256,size,storage_location,created_at)
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100000)
         SELECT ?1+i,'q',printf('%064x',i),1,'disk',0 FROM n",
        [high],
    )
    .expect("insert a large invented backlog");
    for i in 1..=100_000 {
        note.observe(high + i);
    }
    for _ in 0..1_000 {
        let rolled_back = db.transaction().expect("begin an unrelated invented write");
        let unrelated = high + 100_001;
        insert(&rolled_back, "q", unrelated);
        note.observe(unrelated);
        rolled_back
            .rollback()
            .expect("roll back the unrelated write");
    }
    assert_eq!(capacity, WINDOW);
    assert_eq!(candidates.capacity(), capacity);
    assert!(!note.noted(0));
    let ends = Ends::sample(db)
        .expect("sample naming ends")
        .expect("ends below ceiling");
    let read = db
        .transaction()
        .expect("pin the generated naming observation");
    let mut check = Check::new(ends, Arc::clone(&candidates)).expect("allocate the naming check");
    check.read(&read).expect("read invented names");
    check
        .select_actions(&read, "p", 0)
        .expect("select the candidate");
    assert_eq!(check.by_hash.capacity(), WINDOW);
    drop(read);
    let caller = orch_core::store::Caller {
        project: "p".into(),
        principal: orch_core::store::Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let page = db.transaction().expect("begin the generated acting page");
    assert!(matches!(
        crate::sqlite::blob_delete::sweep::retire_checked(
            &page,
            &crate::sqlite::DeletionExclusion::default(),
            &caller,
            (&candidates, 0),
            &check,
            &note,
            1,
        )
        .expect("update the nominated registration"),
        crate::sqlite::blob_delete::sweep::CheckedPage::Page { retired: 0, end: 1 }
    ));
    page.commit().expect("commit the mark");
    assert_eq!(
        db.query_row(
            "SELECT unreferenced_since FROM blobs WHERE rowid=?1",
            [high],
            |r| r.get::<_, i64>(0)
        )
        .expect("read the marked candidate"),
        1
    );
    note.observe(high);
    assert!(note.noted(0));
}

#[tokio::test]
async fn a_whole_round_reaches_an_orphan_behind_a_full_window() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};
    use std::io::Write;

    let (_root, data) = fixture();
    let mut db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented store");
    let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
    let shard = data
        .root()
        .open_dir("blobs")
        .and_then(|blobs| blobs.open_dir("sha256"))
        .and_then(|objects| objects.ensure_dir("42"))
        .expect("open the shared fixture shard");
    let tx = db
        .transaction()
        .expect("seed invented objects in one transaction");
    let mut named = Vec::new();
    let mut next = 0_u64;
    let mut shared_prefix_object = || loop {
        let bytes = next.to_be_bytes();
        next += 1;
        let hash = BlobHash::of(&bytes);
        if hash.as_bytes()[0] == 0x42 {
            break (hash, bytes);
        }
    };
    for index in 0..WINDOW {
        let (hash, bytes) = shared_prefix_object();
        assert_eq!(hash.as_bytes()[0], 0x42);
        let hex = hash.to_string();
        // These objects are already present when the sweep starts. Seed their
        // bytes directly to avoid syncing every publication during setup.
        shard
            .ensure_dir(&hex[2..4])
            .and_then(|directory| directory.create_file(&hex))
            .expect("create a named fixture object")
            .write_all(&bytes)
            .expect("seed the named object's bytes");
        assert_eq!(register(&tx, "p", &bytes), index as i64 + 1);
        tx.execute(
            "INSERT INTO task_attachments VALUES ('p','task',?1,?2)",
            params![index.to_string(), hash.to_string()],
        )
        .expect("name the invented object");
        named.push((hash, bytes));
    }
    let (_, bytes) = shared_prefix_object();
    let orphan = disk.put(&bytes).expect("publish the invented orphan");
    assert_eq!(register(&tx, "p", &bytes), WINDOW as i64 + 1);
    tx.commit().expect("settle the invented rows");
    drop(db);

    let data = Arc::new(data);
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    async fn poll(
        storage: &SqliteStorage,
        owner: &Caller,
        after: Option<String>,
        now: i64,
    ) -> BlobRetirement {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let page = storage
                    .retire_blob_page(
                        owner.clone(),
                        DeletionExclusion::default(),
                        after.clone(),
                        now,
                    )
                    .await
                    .expect("ask for invented retirement");
                if page != BlobRetirement::Checking {
                    break page;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("invented retirement is bounded")
    }
    let mark = || {
        open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("read the orphan mark")
            .query_row(
                "SELECT unreferenced_since FROM blobs WHERE project_id='p' AND sha256=?1",
                [orphan.to_string()],
                |row| row.get::<_, Option<i64>>(0),
            )
            .expect("the orphan registration")
    };

    for _ in 0..2 {
        let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("open one short invented life");
        let page = poll(&storage, &owner, None, 1).await;
        assert!(matches!(
            page,
            BlobRetirement::Page {
                retired: 0,
                next: Some(_)
            }
        ));
        storage.close().await.expect("end the invented life");
        assert_eq!(mark(), None);
        assert_eq!(disk.get(&orphan).expect("the orphan stays"), bytes);
    }

    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open an invented life long enough for a round");
    for (now, expected) in [(1, 0), (1 + super::super::sweep::GRACE_MS, 1)] {
        let BlobRetirement::Page {
            retired: 0, next, ..
        } = poll(&storage, &owner, None, now).await
        else {
            panic!("the first window contains only named objects");
        };
        assert!(next.is_some());
        assert_eq!(
            poll(&storage, &owner, next, now).await,
            BlobRetirement::Page {
                retired: expected,
                next: None
            }
        );
        if expected == 0 {
            assert_eq!(mark(), Some(1));
            assert_eq!(disk.get(&orphan).expect("the marked orphan stays"), bytes);
        }
    }

    let through = storage
        .highest_pending_intent(owner.clone())
        .await
        .expect("sample pending")
        .expect("the retired orphan has an intent");
    let page = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let page = storage
                .replay_pending_blob_page(owner.clone(), 0, through, 1)
                .await
                .expect("walk the invented pending deletions");
            if !page.checking {
                break page;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("invented deletion is bounded");
    assert_eq!(page.settled, 1);
    assert!(matches!(
        disk.get(&orphan),
        Err(crate::blob::BlobError::NotFound(_))
    ));
    for (hash, bytes) in named {
        assert_eq!(disk.get(&hash).expect("each named object stays"), bytes);
    }
    storage.close().await.expect("close the invented store");
}

#[tokio::test]
async fn the_unlink_needs_a_check_that_covers_the_hash() {
    use crate::sqlite::{
        BlobDeleteOutcome, Lane, SqliteStorage, StorageOptions, submit_blob_delete,
    };
    use orch_core::store::{Caller, Principal, intents::IntentPayload};

    let (_root, data) = memory_fixture();
    let disk = crate::blob::DiskBlobStore::open(data.root()).expect("open invented objects");
    let hash = disk
        .put(b"an invented object with pending deletions")
        .expect("publish the object");
    let tail = disk
        .put(b"distinct tail pending deletion")
        .expect("publish the tail");
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("open the invented storage");
    let caller = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let owner = caller.clone();
    let through = storage
        .blob_maintenance_writer()
        .submit(Lane::Maintenance, None, move |tx| {
            let mut intents = crate::sqlite::intents::Intents::new(tx, &owner);
            let mut through = 0;
            for index in 0..=WINDOW {
                let pending = if index == WINDOW { tail } else { hash };
                through = intents
                    .add_intent(
                        &IntentPayload::BlobDelete {
                            hash: pending.to_string(),
                        },
                        1,
                    )?
                    .id;
            }
            Ok(through)
        })
        .expect("admit the invented pending rows")
        .wait()
        .expect("commit the invented pending rows");

    assert_eq!(
        submit_blob_delete(&storage, caller.clone(), 1, 1)
            .expect("admit an uncovered request")
            .wait()
            .expect("answer the uncovered request"),
        BlobDeleteOutcome::Deferred
    );
    assert!(disk.get(&hash).is_ok());

    let (mut after, mut settled) = (0, 0);
    for window in 0..2 {
        let checking = storage
            .replay_pending_blob_page(caller.clone(), after, through, 1)
            .await
            .expect("start an invented naming window");
        assert!(checking.checking);
        let expected_end = if window == 0 { WINDOW as u64 } else { through };
        loop {
            let page = storage
                .replay_pending_blob_page(caller.clone(), after, through, 1)
                .await
                .expect("walk a checked deletion page");
            if page.checking {
                tokio::task::yield_now().await;
                continue;
            }
            assert!(!page.incomplete);
            assert_eq!(page.deferred + page.refused + page.unconfirmed, 0);
            settled += page.settled;
            after = page.next.unwrap_or(through);
            // Storage maintenance checkpoints in production. Without it the log of this walk
            // outgrows a container's 64 MiB `/dev/shm`.
            if settled.is_multiple_of(512) {
                storage
                    .checkpoint()
                    .await
                    .expect("checkpoint the invented log");
            }
            assert!(after <= expected_end);
            if after == expected_end {
                break;
            }
        }
        if window == 0 {
            assert_eq!(settled, WINDOW);
            assert_eq!(
                submit_blob_delete(&storage, caller.clone(), through, 1)
                    .expect("admit the uncovered tail")
                    .wait()
                    .expect("refuse the uncovered tail"),
                BlobDeleteOutcome::Deferred
            );
            assert!(disk.get(&tail).is_ok());
            assert!(matches!(
                disk.get(&hash),
                Err(crate::blob::BlobError::NotFound(_))
            ));
        }
    }
    assert_eq!(settled, WINDOW + 1);
    assert!(matches!(
        disk.get(&tail),
        Err(crate::blob::BlobError::NotFound(_))
    ));
    assert!(matches!(
        disk.get(&hash),
        Err(crate::blob::BlobError::NotFound(_))
    ));
    storage.close().await.expect("close the invented storage");
}

#[tokio::test]
async fn stores_over_the_old_limits_are_collected_on_the_eighth_pass() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    const DAY: i64 = 86_400_000;
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };

    // These stores exceed, respectively, the event row budget, the event byte
    // budget, the attachment row budget, the runs row budget and the total budget.
    for case in 0..5 {
        let (_root, data) = fixture();
        let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
        let orphan = disk
            .put(b"unnamed object")
            .expect("publish invented orphan");
        let named = disk.put(b"named object").expect("publish named bytes");
        let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open invented writer");
        register(&db, "p", b"unnamed object");
        register(&db, "p", b"named object");
        db.execute(
            "INSERT INTO task_attachments VALUES ('p','retained','named',?1)",
            [named.to_string()],
        )
        .expect("name the object");
        let seed = db
            .unchecked_transaction()
            .expect("start fixture population");
        if case == 0 || case == 1 || case == 4 {
            let (rows, bytes) = match case {
                0 => (100_001, 0),
                1 => (1_025, 65_536),
                _ => (50_000, 0),
            };
            seed.execute(
                "INSERT INTO run_events
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 SELECT 'q','synthetic',i,0,'output',
                        '{\"inline\":\"' || hex(zeroblob(?2 / 2)) || '\"}' FROM n",
                params![rows, bytes],
            )
            .expect("seed invented inline events");
        }
        if case == 2 || case == 4 {
            let rows = if case == 2 { 100_001 } else { 50_000 };
            seed.execute(
                "INSERT INTO task_attachments
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 SELECT 'q',printf('t-%d',i),'named',?2 FROM n",
                params![rows, named.to_string()],
            )
            .expect("seed invented attachments");
        }
        if case == 3 {
            seed.execute(
                "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100001)
                 SELECT 'q',printf('r-%d',i),'task','agent','done',1 FROM n",
                [],
            )
            .expect("seed invented runs");
        }
        seed.commit().expect("commit fixture population");
        drop(db);

        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("open invented storage");
        for pass in 1..=8 {
            let now = pass * DAY;
            let mut after = None;
            let mut retired = 0;
            loop {
                match storage
                    .retire_blob_page(
                        owner.clone(),
                        DeletionExclusion::default(),
                        after.clone(),
                        now,
                    )
                    .await
                    .expect("settle invented retirement")
                {
                    BlobRetirement::Checking => tokio::task::yield_now().await,
                    BlobRetirement::Page {
                        retired: rows,
                        next,
                    } => {
                        retired += rows;
                        if next.is_none() {
                            break;
                        }
                        after = next;
                    }
                    other => panic!("case {case}, pass {pass}: {other:?}"),
                }
            }
            assert_eq!(retired, usize::from(pass == 8), "case {case}, pass {pass}");
            assert!(disk.get(&orphan).is_ok(), "case {case}, pass {pass}");
            assert!(disk.get(&named).is_ok(), "case {case}, pass {pass}");
        }
        let end = storage
            .highest_pending_intent(owner.clone())
            .await
            .expect("read the deletion sample")
            .expect("one retirement intent");
        loop {
            let page = storage
                .replay_pending_blob_page(owner.clone(), 0, end, 8 * DAY)
                .await
                .expect("replay the covered deletion");
            if !page.checking {
                assert_eq!(page.settled, 1);
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            disk.get(&orphan),
            Err(crate::blob::BlobError::NotFound(_))
        ));
        assert_eq!(disk.get(&named).expect("named bytes stay"), b"named object");
        storage.close().await.expect("close invented storage");
    }
}

#[tokio::test]
async fn an_open_transaction_cannot_slip_past_the_start() {
    use crate::sqlite::{Lane, SqliteStorage, StorageOptions};
    use std::sync::mpsc;
    use std::time::Duration;

    let (_root, data) = fixture();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let (release, wait) = mpsc::channel();
    let (entered, inside) = mpsc::channel();
    let patience = Duration::from_secs(5);
    let in_progress = writer
        .submit(Lane::Maintenance, None, move |tx| {
            tx.execute(
                "INSERT INTO task_attachments VALUES('p','t','a',?1)",
                [BlobHash::of(b"new name").to_string()],
            )?;
            entered.send(()).expect("signal the open transaction");
            wait.recv_timeout(patience)
                .expect("release the invented commit");
            Ok(())
        })
        .expect("submit the inventoried name");
    inside
        .recv_timeout(patience)
        .expect("open the naming transaction");
    let check = writer
        .begin_blob_names(None)
        .expect("queue start behind the open transaction");
    assert!(writer.wait_for_queued_lane_for_test(Lane::Maintenance, patience));
    release.send(()).expect("allow the existing turn to finish");
    in_progress.wait().expect("commit the name");
    let ends = check
        .wait()
        .expect("settle start")
        .expect("start below the ceiling");
    assert_eq!(ends.attachments, Some(1));
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn import_repair_over_a_live_registration_keeps_the_object() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::task_sql::{TaskSql, writes::TaskWrite};
    use crate::sqlite::{DeletionExclusion, FailureSource, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal, Revision};

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let disk = Arc::new(DiskBlobStore::open(data.root()).expect("open invented objects"));
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let original: orch_domain::Task = serde_json::from_value(serde_json::json!({
        "id": "tsk_import_recovery", "title": "Invented original", "description": "",
        "status": "in_progress", "priority": 2, "labels": [], "attempts": 0, "max_attempts": 3,
        "created_at": "2026-01-01T00:00:00.000Z", "updated_at": "2026-01-01T00:00:00.000Z"
    }))
    .expect("encode an invented original");
    let mut target = original.clone();
    target.description = "invented recovery text ".repeat(4_000);
    let hash = disk
        .put(target.description.as_bytes())
        .expect("publish the existing blob");
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let pristine = original.clone();
    let principal = owner.principal.clone();
    let backing = Arc::clone(&disk);
    let size = target.description.len();
    let state = writer.failure_state();
    let id = writer
        .submit(Lane::Maintenance, None, move |tx| {
            TaskWrite::new(
                TaskSql {
                    tx,
                    project: "p",
                    state,
                    source: FailureSource::Writer,
                    disk: &backing,
                },
                &principal,
            )
            .create(pristine)?;
            BlobReferences::register_published(tx, "p", &hash, size as i64, 1)
                .expect("register already-published bytes");
            Ok(tx.last_insert_rowid())
        })
        .expect("admit import fixture")
        .wait()
        .expect("commit import fixture");

    let candidates = Arc::new(vec![Candidate { id, hash }]);
    let note = Arc::new(Note::new(Arc::clone(&candidates)));
    let ends = writer
        .begin_blob_names(Some(Arc::clone(&note)))
        .expect("start naming")
        .wait()
        .expect("sample naming")
        .expect("bounds below ceiling");
    let mut check = Check::new(ends, Arc::clone(&candidates)).expect("allocate observation");
    let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open invented reader");
    let read = reader.transaction().expect("pin before import");
    check.read(&read).expect("read before import");
    check
        .select_actions(&read, "p", 1)
        .expect("select unnamed registration");
    drop(read);
    assert!(check.acts(0));
    let principal = owner.principal.clone();
    let backing = Arc::clone(&disk);
    let state = writer.failure_state();
    writer
        .submit(Lane::Maintenance, None, move |tx| {
            TaskWrite::new(
                TaskSql {
                    tx,
                    project: "p",
                    state,
                    source: FailureSource::Writer,
                    disk: &backing,
                },
                &principal,
            )
            .recover_import(&original, &target, Revision::ONE, 1)?;
            Ok(())
        })
        .expect("admit the actual import repair")
        .wait()
        .expect("commit the import repair");
    assert!(
        !note.noted(0),
        "the existing live registration is unchanged"
    );

    let page = writer
        .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
            retire_checked(
                tx,
                &DeletionExclusion::default(),
                &owner,
                (&candidates, 0),
                &check,
                &note,
                GRACE_MS + 1,
            )
        })
        .expect("submit the acting page")
        .wait()
        .expect("commit the acting page");
    assert!(matches!(page, CheckedPage::Page { retired: 0, end: 1 }));
    let (mark, refs): (Option<i64>, i64) = reader.query_row(
        "SELECT unreferenced_since, (SELECT count(*) FROM task_blob_refs WHERE sha256=blobs.sha256)
         FROM blobs WHERE rowid=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).expect("read the preserved registration and repaired name");
    assert_eq!((mark, refs), (None, 1));
    assert!(disk.get(&hash).is_ok());
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn a_rolled_back_turn_is_asked_again_with_the_same_check() {
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let (_root, data) = fixture();
    let data = Arc::new(data);
    let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented writer");
    let id = register(&db, "p", b"aged unreferenced blob");
    db.execute("UPDATE blobs SET unreferenced_since=1 WHERE rowid=?1", [id])
        .expect("age the invented blob");
    drop(db);
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let candidates = Arc::new(vec![Candidate {
        id,
        hash: BlobHash::of(b"aged unreferenced blob"),
    }]);
    let note = Arc::new(Note::new(Arc::clone(&candidates)));
    let ends = writer
        .begin_blob_names(Some(Arc::clone(&note)))
        .expect("start the only walk")
        .wait()
        .expect("sample naming")
        .expect("bounds below ceiling");
    let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open invented reader");
    let read = reader.transaction().expect("pin the naming snapshot");
    let mut check = Check::new(ends, Arc::clone(&candidates)).expect("allocate the naming check");
    check.read(&read).expect("read invented names");
    check
        .select_actions(&read, "p", 1)
        .expect("select one retirement");
    drop(read);
    let check = Arc::new(check);
    for rollback in [true, false] {
        let caller = owner.clone();
        let candidates = Arc::clone(&candidates);
        let check = Arc::clone(&check);
        let muted = Arc::clone(&note);
        let result = writer
            .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
                let page = retire_checked(
                    tx,
                    &DeletionExclusion::default(),
                    &caller,
                    (&candidates, 0),
                    &check,
                    &muted,
                    GRACE_MS + 1,
                )?;
                assert!(matches!(page, CheckedPage::Page { retired: 1, end: 1 }));
                if rollback {
                    return Err(SqliteError::Unrepresentable(
                        "invented rollback after the acting page".into(),
                    ));
                }
                Ok(page)
            })
            .expect("admit the acting page")
            .wait();
        assert_eq!(result.is_err(), rollback);
        assert!(
            !note.noted(0),
            "the page's own delete must avoid the writer note"
        );
        let state = reader.query_row(
            "SELECT (SELECT count(*) FROM blobs WHERE rowid=?1), (SELECT count(*) FROM intents)",
            [id],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        ).expect("read committed retirement state");
        assert_eq!(state, (i64::from(rollback), i64::from(!rollback)));
    }
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn a_foreign_commit_voids_retirement_unlink_and_adoption() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::orphans::{AdoptionTurn, adopt};
    use crate::sqlite::blob_delete::submit_covered_blob_delete;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{
        BlobDeleteOutcome, DeletionExclusion, Lane, SqliteStorage, StorageOptions,
    };
    use orch_core::store::{Caller, Principal, intents::IntentPayload};

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let disk = Arc::new(DiskBlobStore::open(data.root()).expect("open invented disk"));
    let retirement = disk
        .put(b"aged registration")
        .expect("seed retirement bytes");
    let pending = disk.put(b"pending deletion").expect("seed deletion bytes");
    let adoption = disk
        .put(b"unregistered adoption")
        .expect("seed adoption bytes");
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let caller = owner.clone();
    let (id, intent) = writer
        .submit(Lane::Maintenance, None, move |tx| {
            let id = register(tx, "p", b"aged registration");
            tx.execute("UPDATE blobs SET unreferenced_since=1 WHERE rowid=?1", [id])?;
            let intent = crate::sqlite::intents::Intents::new(tx, &caller).add_intent(
                &IntentPayload::BlobDelete {
                    hash: pending.to_string(),
                },
                1,
            )?;
            Ok((id, intent.id))
        })
        .expect("admit fixture setup")
        .wait()
        .expect("commit fixture setup");
    let rows = Arc::new(vec![Candidate {
        id,
        hash: retirement,
    }]);
    let note = Arc::new(Note::new(Arc::clone(&rows)));
    let ends = writer
        .begin_blob_names(Some(Arc::clone(&note)))
        .expect("start observation")
        .wait()
        .expect("sample naming ends")
        .expect("ends below ceiling");
    let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the invented reader");
    let read = reader.transaction().expect("pin the shared observation");
    let mut retire = Check::new(ends, Arc::clone(&rows)).expect("allocate retirement observation");
    retire.read(&read).expect("read retirement names");
    retire
        .select_actions(&read, "p", 1)
        .expect("select the retirement");
    assert!(retire.acts(0));
    let mut delete = Check::new(
        ends,
        Arc::new(vec![Candidate {
            id: intent as i64,
            hash: pending,
        }]),
    )
    .expect("allocate deletion observation");
    delete.read(&read).expect("read deletion names");
    let mut take = Check::allocate(
        ends,
        Candidates::Adoption {
            hashes: Arc::new(vec![adoption]),
            start: 0,
        },
    )
    .expect("allocate adoption observation");
    take.read(&read).expect("read adoption names");
    drop(read);
    assert_eq!(delete.named(&pending), Some(false));
    assert_eq!(take.named(&adoption), Some(false));

    let foreign = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open another connection to the invented database");
    foreign
        .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get::<_, i64>(0))
        .expect("checkpoint the invented WAL");
    let (retire, delete, take) = writer
        .submit(Lane::Maintenance, None, move |tx| {
            assert!(retire.still_valid(tx)? && delete.still_valid(tx)? && take.still_valid(tx)?);
            Ok((retire, delete, take))
        })
        .expect("admit all three version checks")
        .wait()
        .expect("passive checkpoint keeps all three");
    insert(&foreign, "q", 10);
    let caller = owner.clone();
    let result = writer
        .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
            retire_checked(
                tx,
                &DeletionExclusion::default(),
                &caller,
                (&rows, 0),
                &retire,
                &note,
                GRACE_MS + 1,
            )
        })
        .expect("admit retirement after a foreign commit")
        .wait()
        .expect("observe the retirement refusal");
    assert!(matches!(result, CheckedPage::Invalidated));
    assert_eq!(
        submit_covered_blob_delete(
            &storage,
            owner.clone(),
            intent,
            GRACE_MS + 1,
            Some(Arc::new(delete))
        )
        .expect("admit deletion after a foreign commit")
        .wait()
        .expect("observe the deletion refusal"),
        BlobDeleteOutcome::NamingInvalid
    );
    assert_eq!(
        adopt(
            writer,
            Arc::clone(&disk),
            owner,
            adoption,
            GRACE_MS + 1,
            Arc::new(take)
        )
        .expect("observe the adoption refusal"),
        AdoptionTurn::Invalidated
    );
    let (age, pending_intents, registrations) = reader
        .query_row(
            "SELECT (SELECT unreferenced_since FROM blobs WHERE rowid=?1),
                (SELECT count(*) FROM intents WHERE done_at IS NULL),
                (SELECT count(*) FROM blobs WHERE sha256=?2)",
            params![id, adoption.to_string()],
            |r| {
                Ok((
                    r.get::<_, Option<i64>>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .expect("read the retained state");
    assert_eq!((age, pending_intents, registrations), (Some(1), 1, 0));
    assert!(
        disk.get(&retirement).is_ok() && disk.get(&pending).is_ok() && disk.get(&adoption).is_ok()
    );
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn a_new_name_in_every_table_keeps_the_object() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{BlobRetirement, DeletionExclusion, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let owner = |project: &str| Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    for family in [
        "event",
        "prompt",
        "attachment",
        "task",
        "entity",
        "message",
        "retry",
    ] {
        for project in ["p", "q"] {
            let (_root, data) = fixture();
            let data = Arc::new(data);
            let mut bytes = format!("invented {family} in {project}").into_bytes();
            if family == "event" {
                bytes.resize(65_537, b'x');
            }
            let disk = DiskBlobStore::open(data.root()).expect("open invented object store");
            let hash = disk.put(&bytes).expect("publish invented bytes");
            let equivalent = bytes.clone();
            let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
                .expect("open invented storage");
            let writer = storage.blob_maintenance_writer();
            let id = writer
                .submit(Lane::Maintenance, None, move |tx| {
                    let id = register(tx, "p", &equivalent);
                    tx.execute("UPDATE blobs SET unreferenced_since=1 WHERE rowid=?1", [id])?;
                    Ok(id)
                })
                .expect("admit fixture registration")
                .wait()
                .expect("commit fixture registration");
            let candidates = Arc::new(vec![Candidate { id, hash }]);
            let note = Arc::new(Note::new(Arc::clone(&candidates)));
            let ends = writer
                .begin_blob_names(Some(Arc::clone(&note)))
                .expect("start observation")
                .wait()
                .expect("sample names")
                .expect("ends below the ceiling");
            let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
                .expect("open the invented reader");
            let read = reader.transaction().expect("pin the naming read");
            let mut check =
                Check::new(ends, Arc::clone(&candidates)).expect("allocate observation");
            check.read(&read).expect("observe before the new name");
            check
                .select_actions(&read, "p", 1)
                .expect("select the aged registration");
            assert!(check.acts(0));
            drop(read);

            let length = bytes.len() as i64;
            writer.submit(Lane::Maintenance, None, move |tx| {
                BlobReferences::register_published(tx, project, &hash, length, 2)
                    .expect("register the new name in the same unit");
                let hex = hash.to_string();
                match family {
                    "event" => tx.execute(
                        "INSERT INTO run_events VALUES(?1,'invented',0,0,'output',json_array('orch.event.blob.v1',?2))",
                        params![project, hex],
                    )?,
                    "prompt" => tx.execute(
                        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision,prompt_sha256)
                         VALUES (?1,'run','task','agent','done',1,?2)",
                        params![project, hex],
                    )?,
                    "attachment" => tx.execute(
                        "INSERT INTO task_attachments VALUES (?1,'task','attachment',?2)",
                        params![project, hex],
                    )?,
                    "task" => tx.execute(
                        "INSERT INTO task_blob_refs VALUES (?1,'task','/description',0,?2,?3)",
                        params![project, hex, length],
                    )?,
                    "entity" | "message" => tx.execute(
                        "INSERT INTO entity_blob_refs VALUES (?1,?2,0,'generic','/body',0,?3,?4)",
                        params![project, if family == "entity" { "goal" } else { "message" }, hex, length],
                    )?,
                    "retry" => tx.execute(
                        "INSERT INTO retry_blob_refs VALUES (?1,'task',0,?2,?3)",
                        params![project, hex, length],
                    )?,
                    _ => unreachable!("known naming family"),
                };
                Ok(())
            }).expect("admit a same-unit naming write").wait().expect("commit a new name");
            let caller = owner("p");
            let result = writer
                .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
                    retire_checked(
                        tx,
                        &DeletionExclusion::default(),
                        &caller,
                        (&candidates, 0),
                        &check,
                        &note,
                        GRACE_MS + 1,
                    )
                })
                .expect("act after publication")
                .wait()
                .expect("commit acting check");
            assert!(
                matches!(result, CheckedPage::Page { retired: 0, end: 1 }),
                "{family}, {project}"
            );
            assert_eq!(
                disk.get(&hash).expect("the new name keeps the bytes"),
                bytes
            );
            let mark = reader
                .query_row(
                    "SELECT unreferenced_since FROM blobs WHERE project_id=?1 AND sha256=?2",
                    params![project, hash.to_string()],
                    |r| r.get::<_, Option<i64>>(0),
                )
                .expect("keep the new registration without a mark");
            assert_eq!(mark, None, "{family}, {project}");

            if project == "q" {
                writer
                    .submit(Lane::Maintenance, None, |tx| {
                        tx.execute("DELETE FROM run_events", [])?;
                        tx.execute("DELETE FROM runs", [])?;
                        tx.execute("DELETE FROM task_attachments", [])?;
                        tx.execute("DELETE FROM task_blob_refs", [])?;
                        tx.execute("DELETE FROM entity_blob_refs", [])?;
                        tx.execute("DELETE FROM retry_blob_refs", [])?;
                        Ok(())
                    })
                    .expect("admit pruning")
                    .wait()
                    .expect("drop the invented name");
                let step = |project: &str, now| {
                    let caller = owner(project);
                    let storage = &storage;
                    async move {
                        loop {
                            let page = storage
                                .retire_blob_page(
                                    caller.clone(),
                                    DeletionExclusion::default(),
                                    None,
                                    now,
                                )
                                .await
                                .expect("check the cross-project grace");
                            if page != BlobRetirement::Checking {
                                break page;
                            }
                            tokio::task::yield_now().await;
                        }
                    }
                };
                let named_unmark = GRACE_MS + 2;
                assert!(matches!(
                    step("q", named_unmark).await,
                    BlobRetirement::Page {
                        retired: 0,
                        next: None
                    }
                ));
                for caller in ["p", "q"] {
                    assert!(
                        matches!(
                            step(caller, named_unmark + GRACE_MS - 1).await,
                            BlobRetirement::Page { retired: 0, .. }
                        ),
                        "{family} through grace"
                    );
                }
                assert_eq!(
                    disk.get(&hash)
                        .expect("the shared bytes remain through grace"),
                    bytes
                );
            }
            storage.close().await.expect("close invented storage");
        }
    }
}

#[tokio::test]
async fn a_referenced_blob_is_never_deleted() {
    use crate::blob::{BlobError, DiskBlobStore};
    use crate::sqlite::{Lane, SqliteStorage, StorageOptions, intents::Intents};
    use orch_core::store::{Caller, Principal, intents::IntentPayload};
    use std::time::Duration;

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
    let kept = b"named by another project after retirement";
    let named = disk.put(kept).expect("publish bytes to keep");
    let orphan = disk.put(b"still unnamed").expect("publish bytes to delete");
    let caller = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let owner = caller.clone();
    let through = writer
        .submit(Lane::Maintenance, None, move |tx| {
            // Model two retired registrations whose intent has yet to be performed.
            let mut intents = Intents::new(tx, &owner);
            intents.add_intent(
                &IntentPayload::BlobDelete {
                    hash: named.to_string(),
                },
                1,
            )?;
            Ok(intents
                .add_intent(
                    &IntentPayload::BlobDelete {
                        hash: orphan.to_string(),
                    },
                    1,
                )?
                .id)
        })
        .expect("admit synthetic pending intents")
        .wait()
        .expect("commit synthetic pending intents");

    let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the old fixture reader");
    let old = reader.transaction().expect("pin a pre-name snapshot");
    let attachments = |db: &rusqlite::Connection| {
        db.query_row(
            "SELECT count(*) FROM task_attachments WHERE project_id='q' AND sha256=?1",
            [named.to_string()],
            |row| row.get::<_, i64>(0),
        )
        .expect("read the named attachment count")
    };
    assert_eq!(attachments(&old), 0);
    writer
        .submit(Lane::Maintenance, None, move |tx| {
            BlobReferences::register_published(tx, "q", &named, kept.len() as i64, 2)
                .expect("register the other project's published bytes");
            tx.execute(
                "INSERT INTO task_attachments VALUES('q','task','attachment',?1)",
                [named.to_string()],
            )?;
            Ok(())
        })
        .expect("admit the other project's name")
        .wait()
        .expect("commit the other project's name");
    let fresh = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open a fresh fixture reader");
    assert_eq!(attachments(&fresh), 1);
    drop(fresh);

    let page = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let page = storage
                .replay_pending_blob_page(caller.clone(), 0, through, 3)
                .await
                .expect("replay both pending deletions");
            if !page.checking {
                break page;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both intents settle while the old snapshot stays open");
    assert_eq!((page.scanned, page.settled, page.next), (2, 2, None));
    assert_eq!(attachments(&old), 0);
    assert_eq!(disk.get(&named).expect("the referenced bytes stay"), kept);
    assert!(matches!(disk.get(&orphan), Err(BlobError::NotFound(_))));
    drop(old);
    drop(reader);
    drop(disk);
    storage.close().await.expect("close the invented storage");
    drop(storage);

    let reopened = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("reopen the same invented database");
    assert_eq!(
        reopened
            .highest_pending_intent(caller)
            .await
            .expect("read the reopened pending bound"),
        None
    );
    let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("read the reopened database");
    assert_eq!(attachments(&reader), 1);
    let disk = DiskBlobStore::open(data.root()).expect("reopen the invented objects");
    assert_eq!(
        disk.get(&named)
            .expect("the referenced bytes survive reopen"),
        kept
    );
    assert!(matches!(disk.get(&orphan), Err(BlobError::NotFound(_))));
    reopened.close().await.expect("close reopened storage");
}

#[tokio::test]
async fn an_attachment_alone_keeps_a_blob_against_a_stale_delete() {
    use crate::blob::{BlobError, DiskBlobStore};
    use crate::sqlite::{Lane, SqliteStorage, StorageOptions, intents::Intents};
    use orch_core::store::{Caller, Principal, intents::IntentPayload};
    use std::time::Duration;

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
    let kept = b"named by an attachment that has no registration";
    let named = disk.put(kept).expect("publish bytes to keep");
    let orphan = disk.put(b"never named").expect("publish bytes to delete");
    let caller = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let owner = caller.clone();
    let through = writer
        .submit(Lane::Maintenance, None, move |tx| {
            // The other project's attachment is the only row naming these bytes:
            // no registration and no indexed reference protects them.
            tx.execute(
                "INSERT INTO task_attachments VALUES('q','task','attachment',?1)",
                [named.to_string()],
            )?;
            let mut intents = Intents::new(tx, &owner);
            intents.add_intent(
                &IntentPayload::BlobDelete {
                    hash: named.to_string(),
                },
                1,
            )?;
            Ok(intents
                .add_intent(
                    &IntentPayload::BlobDelete {
                        hash: orphan.to_string(),
                    },
                    1,
                )?
                .id)
        })
        .expect("admit the synthetic attachment and stale intents")
        .wait()
        .expect("commit the synthetic attachment and stale intents");
    let other_names = |db: &rusqlite::Connection| {
        db.query_row(
            "SELECT (SELECT count(*) FROM blobs WHERE sha256=?1)
                  + (SELECT count(*) FROM task_blob_refs WHERE sha256=?1)
                  + (SELECT count(*) FROM entity_blob_refs WHERE sha256=?1)
                  + (SELECT count(*) FROM retry_blob_refs WHERE sha256=?1)",
            [named.to_string()],
            |row| row.get::<_, i64>(0),
        )
        .expect("count the other protections of the named bytes")
    };
    let before = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("read the arranged database");
    assert_eq!(other_names(&before), 0);
    drop(before);

    let page = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let page = storage
                .replay_pending_blob_page(caller.clone(), 0, through, 3)
                .await
                .expect("replay both pending deletions");
            if !page.checking {
                break page;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both stale intents settle");
    assert_eq!((page.scanned, page.settled, page.next), (2, 2, None));
    assert_eq!(
        disk.get(&named).expect("the attached bytes stay"),
        kept,
        "the attachment alone keeps the exact bytes"
    );
    assert!(matches!(disk.get(&orphan), Err(BlobError::NotFound(_))));
    assert_eq!(
        storage
            .highest_pending_intent(caller)
            .await
            .expect("read the pending bound"),
        None
    );
    let after = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("read the settled database");
    assert_eq!(other_names(&after), 0);
    drop(after);
    storage.close().await.expect("close the invented storage");
}

#[tokio::test]
async fn a_lost_answer_keeps_the_exact_pending_hashes() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::test_support::{self, CommitFault};
    use crate::sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_root, data) = fixture();
        let data = Arc::new(data);
        let disk = DiskBlobStore::open(data.root()).expect("open the invented object store");
        let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented initializer");
        let candidates: Vec<_> = [b"first pending hash", b"other pending hash"]
            .into_iter()
            .map(|bytes| {
                let hash = disk.put(bytes).expect("publish generated bytes");
                let id = register(&db, "p", bytes);
                Candidate { id, hash }
            })
            .collect();
        db.execute("UPDATE blobs SET unreferenced_since=1", [])
            .expect("age invented files");
        drop(db);

        let (storage, control) = test_support::open(Arc::clone(&data), StorageOptions::default())
            .expect("open invented storage with a commit fault");
        let writer = storage.blob_maintenance_writer();
        let candidates = Arc::new(candidates);
        let note = Arc::new(Note::new(Arc::clone(&candidates)));
        let ends = writer
            .begin_blob_names(Some(Arc::clone(&note)))
            .expect("admit naming start")
            .wait()
            .expect("sample naming bounds")
            .expect("bounds below the ceiling");
        let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open an invented reader");
        let read = reader.transaction().expect("pin the naming snapshot");
        let mut check = Check::new(ends, Arc::clone(&candidates)).expect("allocate naming check");
        check.read(&read).expect("cover both unnamed hashes");
        check
            .select_actions(&read, "p", 1)
            .expect("select their retirements");
        drop(read);
        let now = GRACE_MS + 1;
        let caller = owner.clone();
        let acted = Arc::clone(&candidates);
        control
            .arm(fault)
            .expect("arm the acting retirement commit");
        let unknown = writer
            .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
                let page = retire_checked(
                    tx,
                    &DeletionExclusion::default(),
                    &caller,
                    (&acted, 0),
                    &check,
                    &note,
                    now,
                )?;
                assert!(matches!(page, CheckedPage::Page { retired: 2, end: 2 }));
                Ok(page)
            })
            .expect("admit the acting retirement")
            .wait();
        assert!(unknown.is_err(), "{fault:?}");
        let hashes = || {
            reader.prepare("SELECT json_extract(payload,'$.hash') FROM intents WHERE done_at IS NULL ORDER BY id")
                .expect("read unconfirmed pending hashes")
                .query_map([], |r| r.get::<_, String>(0)).expect("visit the pending hashes")
                .collect::<rusqlite::Result<Vec<_>>>().expect("read exact pending hashes")
        };
        let expected: Vec<_> = candidates.iter().map(|row| row.hash.to_string()).collect();
        let committed = fault == CommitFault::CommittedUnknown;
        assert_eq!(
            hashes().as_slice(),
            if committed { expected.as_slice() } else { &[] }
        );
        assert_eq!(
            storage
                .retire_blob_page(owner.clone(), DeletionExclusion::default(), None, now)
                .await
                .expect("refuse retirement until reopen"),
            BlobRetirement::Deferred
        );
        assert!(candidates.iter().all(|row| disk.get(&row.hash).is_ok()));
        storage.close().await.expect("close the unconfirmed writer");

        let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("reopen the invented storage");
        if !committed {
            loop {
                match storage
                    .retire_blob_page(owner.clone(), DeletionExclusion::default(), None, now)
                    .await
                    .expect("retire the still-registered files")
                {
                    BlobRetirement::Checking => tokio::task::yield_now().await,
                    BlobRetirement::Page {
                        retired: 2,
                        next: None,
                    } => break,
                    other => panic!("unexpected retirement outcome {other:?}"),
                }
            }
        }
        assert_eq!(hashes(), expected);
        let end = storage
            .highest_pending_intent(owner.clone())
            .await
            .expect("read the pending sample")
            .expect("the exact pending hashes remain");
        let first = storage
            .replay_pending_blob_page(owner.clone(), 0, end, now)
            .await
            .expect("request a fresh deletion observation");
        assert!(first.checking);
        assert!(candidates.iter().all(|row| disk.get(&row.hash).is_ok()));
        loop {
            let page = storage
                .replay_pending_blob_page(owner.clone(), 0, end, now)
                .await
                .expect("complete fresh deletion replay");
            if !page.checking {
                assert_eq!((page.settled, page.next), (2, None));
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(hashes().is_empty());
        assert!(candidates.iter().all(|row| matches!(
            disk.get(&row.hash),
            Err(crate::blob::BlobError::NotFound(_))
        )));
        storage
            .close()
            .await
            .expect("close reopened invented storage");
    }
}

#[test]
fn a_turn_does_the_same_work_on_a_large_store() {
    use crate::sqlite::DeletionExclusion;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use orch_core::store::{Caller, Principal};
    use std::sync::atomic::AtomicUsize;

    fn one_store(projects: i64, events: i64) -> usize {
        let owner = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let (_root, data) = fixture();
        let mut connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open the invented writer");
        let db = connection.for_migration();
        db.execute("DELETE FROM projects WHERE id='q'", [])
            .expect("create one original project");
        if projects > 1 {
            db.execute(
                "INSERT INTO projects
                 WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 SELECT 'q-'||i,'q-'||i,'owner-'||i,'active',0,1 FROM n",
                [projects],
            )
            .expect("seed the remaining invented projects");
        }
        db.execute(
            "INSERT INTO blobs
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<129)
             SELECT 'p',printf('%064x',i),1,'disk',0,1 FROM n",
            [],
        )
        .expect("seed a bounded window with changes");
        run_rows(db, "old-run", events, "{}");
        let ends = Ends::sample(db)
            .expect("sample fixed naming ends")
            .expect("bounds below the ceiling");
        let read = db.transaction().expect("pin the generated naming snapshot");
        let Pick::Window { candidates, .. } =
            pick(&read, "p", None, WINDOW).expect("pick the window")
        else {
            panic!("the generated store has a window");
        };
        let candidates = Arc::new(candidates);
        let note = Note::new(Arc::clone(&candidates));
        let mut check =
            Check::new(ends, Arc::clone(&candidates)).expect("allocate the observation");
        check
            .read(&read)
            .expect("observe the complete generated history");
        check
            .select_actions(&read, "p", 1)
            .expect("select the generated changes");
        drop(read);

        let mut first_steps = None;
        let mut cursor = 0;
        let mut retired_total = 0;
        let limit = (4096 / projects).clamp(1, 128) as usize;
        while cursor < candidates.len() {
            let counter = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&counter);
            db.progress_handler(
                1,
                Some(move || {
                    observed.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
            .expect("observe the acting VM");
            let page = db.transaction().expect("begin the generated acting turn");
            let result = retire_checked(
                &page,
                &DeletionExclusion::default(),
                &owner,
                (&candidates, cursor),
                &check,
                &note,
                GRACE_MS + 1,
            )
            .expect("retire a bounded page");
            page.commit().expect("commit at FULL");
            first_steps.get_or_insert_with(|| counter.load(Ordering::Relaxed));
            db.progress_handler(0, None::<fn() -> bool>)
                .expect("drop the VM counter");
            let CheckedPage::Page { retired, end } = result else {
                panic!("the checked reservation can act");
            };
            let expected = limit.min(candidates.len() - cursor);
            assert_eq!((retired, end - cursor), (expected, expected));
            cursor = end;
            retired_total += retired;
        }
        assert_eq!(retired_total, 129);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM intents WHERE done_at IS NULL",
                [],
                |r| r.get::<_, i64>(0)
            )
            .expect("one pending intent per generated registration"),
            129
        );
        first_steps.expect("the first writer turn was measured")
    }

    let small = one_store(1, 3_000);
    let large = one_store(1, 300_000);
    assert_eq!(small, large, "the writer VM does not scan event history");
    for projects in [32, 200, 4096, 5000] {
        assert!(
            one_store(projects, 1) > 0,
            "the computed page width is exercised at {projects} projects"
        );
    }
}

#[tokio::test]
async fn a_life_that_stops_early_loses_only_progress() {
    use crate::blob::DiskBlobStore;
    use crate::sqlite::blob_delete::sweep::GRACE_MS;
    use crate::sqlite::{BlobRetirement, DeletionExclusion, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let disk = DiskBlobStore::open(data.root()).expect("open invented files");
    let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
        .expect("open the invented initializer");
    let hashes: Vec<_> = (0_u64..129)
        .map(|n| {
            let bytes = n.to_be_bytes();
            register(&db, "p", &bytes);
            disk.put(&bytes).expect("publish invented bytes")
        })
        .collect();
    let open = || {
        SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("open another synthetic life")
    };
    let counts = || {
        db.query_row(
            "SELECT (SELECT count(*) FROM blobs WHERE unreferenced_since IS NOT NULL),
                    (SELECT count(*) FROM blobs),
                    (SELECT count(*) FROM intents WHERE done_at IS NULL)",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .expect("read the durable snapshot")
    };
    let times = |after: Option<String>, now, storage: &SqliteStorage| {
        let storage = storage.clone();
        let caller = owner.clone();
        async move {
            loop {
                let page = storage
                    .retire_blob_page(
                        caller.clone(),
                        DeletionExclusion::default(),
                        after.clone(),
                        now,
                    )
                    .await
                    .expect("retire one page");
                if page != BlobRetirement::Checking {
                    return page;
                }
                tokio::task::yield_now().await;
            }
        }
    };

    for finish_first in [false, true] {
        let storage = open();
        assert_eq!(
            storage
                .retire_blob_page(owner.clone(), DeletionExclusion::default(), None, 1)
                .await
                .expect("start a retirement observation"),
            BlobRetirement::Checking
        );
        if finish_first {
            storage.finish_retirement_observation_for_test().await;
        }
        storage.close().await.expect("stop before an acting page");
        assert_eq!(counts(), (0, 129, 0));
        assert!(hashes.iter().all(|hash| disk.get(hash).is_ok()));
    }

    for _ in 0..2 {
        let storage = open();
        storage
            .blob_maintenance_writer()
            .submit(Lane::Maintenance, None, |tx| {
                for n in 0_u64..128 {
                    register(tx, "p", &n.to_be_bytes());
                }
                Ok(())
            })
            .expect("admit the older publications")
            .wait()
            .expect("commit the older publications");
        assert!(matches!(
            times(None, 1, &storage).await,
            BlobRetirement::Page {
                retired: 0,
                next: Some(_)
            }
        ));
        storage.close().await.expect("end the short marking life");
        assert_eq!(counts(), (128, 129, 0));
        let late: Option<i64> = db
            .query_row(
                "SELECT unreferenced_since FROM blobs WHERE rowid=129",
                [],
                |r| r.get(0),
            )
            .expect("the orphan beyond the first committed page remains");
        assert_eq!(late, None);
    }

    let storage = open();
    // The older objects are already marked, so this round reaches the last row.
    assert!(matches!(
        times(None, 1, &storage).await,
        BlobRetirement::Page {
            retired: 0,
            next: None
        }
    ));
    assert_eq!(counts(), (129, 129, 0));
    let now = GRACE_MS + 1;
    assert!(matches!(
        times(None, now, &storage).await,
        BlobRetirement::Page {
            retired: 128,
            next: Some(_)
        }
    ));
    storage
        .close()
        .await
        .expect("stop after the first retirement commit");
    assert_eq!(counts(), (1, 1, 128));
    assert!(hashes.iter().all(|hash| disk.get(hash).is_ok()));

    let storage = open();
    assert!(matches!(
        times(None, now, &storage).await,
        BlobRetirement::Page {
            retired: 1,
            next: None
        }
    ));
    let end = storage
        .highest_pending_intent(owner.clone())
        .await
        .expect("sample the invented deletion walk")
        .expect("the committed intents are pending");
    assert_eq!(end, 129);
    assert!(
        storage
            .replay_pending_blob_page(owner.clone(), 0, end, now)
            .await
            .expect("start the deletion observation")
            .checking
    );
    storage
        .close()
        .await
        .expect("stop before the first unlink turn");
    assert_eq!(counts(), (0, 0, 129));
    assert!(hashes.iter().all(|hash| disk.get(hash).is_ok()));

    let storage = open();
    let (mut cursor, mut settled) = (0, 0);
    loop {
        let page = storage
            .replay_pending_blob_page(owner.clone(), cursor, end, now)
            .await
            .expect("replay with the fresh observation");
        if page.checking {
            tokio::task::yield_now().await;
            continue;
        }
        settled += page.settled;
        let Some(next) = page.next else { break };
        cursor = next;
    }
    assert_eq!(settled, 129);
    assert_eq!(counts(), (0, 0, 0));
    assert!(
        hashes
            .iter()
            .all(|hash| matches!(disk.get(hash), Err(crate::blob::BlobError::NotFound(_))))
    );
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn cuts_in_pick_and_in_the_naming_read_keep_every_row() {
    use crate::sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};
    use std::{sync::mpsc, task::Poll, time::Duration};

    let caller = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let patience = Duration::from_secs(10);
    for during_pick in [true, false] {
        let (_root, data) = fixture();
        let data = Arc::new(data);
        let setup = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open invented setup");
        setup
            .execute(
                "INSERT INTO blobs
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4097)
             SELECT 'p',printf('%064x',i),1,'disk',0,NULL FROM n",
                [],
            )
            .expect("create invented candidates");
        run_rows(&setup, "old-run", 10_000, "{}");
        drop(setup);

        let armed = Arc::new(AtomicBool::new(false));
        let probe = Arc::clone(&armed);
        let (arrive, entered) = tokio::sync::oneshot::channel();
        let mut arrive = Some(arrive);
        let (release, wait) = mpsc::channel::<()>();
        let storage = SqliteStorage::open(
            Arc::clone(&data),
            StorageOptions {
                reader_progress: Some(Box::new(move || {
                    if probe.swap(false, Ordering::SeqCst) {
                        arrive
                            .take()
                            .expect("the synthetic gate fires once")
                            .send(())
                            .expect("signal activity in the read");
                        let _released = wait.recv_timeout(patience);
                    }
                    false
                })),
                ..StorageOptions::default()
            },
        )
        .expect("open the invented storage with a read gate");

        if during_pick {
            armed.store(true, Ordering::SeqCst);
            let mut pick = Box::pin(storage.retire_blob_page(
                caller.clone(),
                DeletionExclusion::default(),
                None,
                1,
            ));
            tokio::select! {
                result = &mut pick => panic!("pick completed before the read gate: {result:?}"),
                arrived = tokio::time::timeout(patience, entered) => {
                    arrived.expect("pick entered the gate").expect("pick signalled activity");
                }
            }
            drop(pick);
        } else {
            assert_eq!(
                storage
                    .retire_blob_page(caller.clone(), DeletionExclusion::default(), None, 1)
                    .await
                    .expect("start the nomination"),
                BlobRetirement::Checking
            );
            armed.store(true, Ordering::SeqCst);
            tokio::time::timeout(patience, entered)
                .await
                .expect("the naming read entered the gate")
                .expect("the naming read signalled activity");
        }
        let mut closing = Box::pin(storage.close());
        let result = futures::poll!(&mut closing);
        release.send(()).expect("release the interrupted read");
        match result {
            Poll::Ready(result) => result.expect("close invented storage"),
            Poll::Pending => closing.await.expect("close after releasing the gate"),
        };

        let db = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("read the abandoned synthetic work");
        let snapshot = db.query_row(
            "SELECT count(*),count(unreferenced_since),(SELECT count(*) FROM intents) FROM blobs",
            [],
            |r| Ok((r.get::<_, i64>(0)?,r.get::<_, i64>(1)?,r.get::<_, i64>(2)?)),
        ).expect("read retained rows");
        assert_eq!(snapshot, (4097, 0, 0), "during_pick={during_pick}");
    }
}

#[tokio::test]
async fn a_late_run_row_keeps_all_four_old_event_names() {
    use crate::blob::{BlobAdoptionOutcome, DiskBlobStore};
    use crate::sqlite::blob_delete::orphans::{AdoptionTurn, adopt};
    use crate::sqlite::blob_delete::submit_covered_blob_delete;
    use crate::sqlite::blob_delete::sweep::{CheckedPage, GRACE_MS, retire_checked};
    use crate::sqlite::{
        BlobDeleteOutcome, DeletionExclusion, Lane, SqliteStorage, StorageOptions,
    };
    use orch_core::store::{Caller, Principal, intents::IntentPayload};

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let disk = Arc::new(DiskBlobStore::open(data.root()).expect("open invented files"));
    let mut hashes = Vec::new();
    for index in 0_u8..4 {
        hashes.push(disk.put(&[index]).expect("publish a named fixture"));
    }
    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented storage");
    let writer = storage.blob_maintenance_writer();
    let selected = hashes.clone();
    let caller = owner.clone();
    let (rows, intent) = writer.submit(Lane::Maintenance, None, move |tx| {
        let id = register(tx, "p", &[0]);
        let old = register(tx, "p", &[1]);
        tx.execute("UPDATE blobs SET unreferenced_since=1 WHERE rowid=?1", [old])?;
        for (seq, hash) in selected.iter().enumerate() {
            tx.execute(
                "INSERT INTO run_events VALUES('p','late-run',?1,0,'output',json_array('orch.event.blob.v1',?2))",
                params![seq as i64, hash.to_string()],
            )?;
        }
        let pending = crate::sqlite::intents::Intents::new(tx, &caller)
            .add_intent(&IntentPayload::BlobDelete { hash: selected[2].to_string() }, 1)?;
        Ok((vec![Candidate { id, hash: selected[0] }, Candidate { id: old, hash: selected[1] }], pending.id))
    }).expect("admit the old imported events").wait().expect("commit the old imported events");
    let rows = Arc::new(rows);
    let note = Arc::new(Note::new(Arc::clone(&rows)));
    let ends = writer
        .begin_blob_names(Some(Arc::clone(&note)))
        .expect("start observation")
        .wait()
        .expect("sample before the run row appears")
        .expect("unsaturated ends");
    writer
        .submit(Lane::Maintenance, None, |tx| {
            tx.execute(
                "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
             VALUES('p','late-run','task','agent','done',1)",
                [],
            )?;
            Ok(())
        })
        .expect("admit the late run row")
        .wait()
        .expect("commit that row");

    let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the invented observer");
    let tx = reader.transaction().expect("pin the observation");
    let mut retirement = Check::new(ends, Arc::clone(&rows)).expect("allocate retirement check");
    retirement.read(&tx).expect("read the preexisting events");
    retirement
        .select_actions(&tx, "p", 1)
        .expect("choose only the marked name to clear");
    assert!(!retirement.acts(0));
    assert!(retirement.acts(1));
    assert_eq!((retirement.old, retirement.late), (0, 5));

    let mut delete = Check::new(
        ends,
        Arc::new(vec![Candidate {
            id: intent as i64,
            hash: hashes[2],
        }]),
    )
    .expect("allocate deletion check");
    delete
        .read(&tx)
        .expect("observe the pending hash's old name");
    let mut adopt_check = Check::allocate(
        ends,
        Candidates::Adoption {
            hashes: Arc::new(vec![hashes[3]]),
            start: 0,
        },
    )
    .expect("allocate adoption check");
    adopt_check
        .read(&tx)
        .expect("observe the adoption hash's old name");
    drop(tx);

    let caller = owner.clone();
    let now = GRACE_MS + 1;
    let page = writer
        .submit_blob_retirement(CheckedPage::Deferred, move |tx| {
            retire_checked(
                tx,
                &DeletionExclusion::default(),
                &caller,
                (&rows, 0),
                &retirement,
                &note,
                now,
            )
        })
        .expect("admit the selected retirement page")
        .wait()
        .expect("settle the selected page");
    assert!(matches!(page, CheckedPage::Page { retired: 0, end: 2 }));
    assert_eq!(
        submit_covered_blob_delete(&storage, owner.clone(), intent, now, Some(Arc::new(delete)))
            .expect("admit the deletion recheck")
            .wait()
            .expect("settle the retained deletion"),
        BlobDeleteOutcome::Retained,
    );
    assert_eq!(
        adopt(
            writer,
            Arc::clone(&disk),
            owner,
            hashes[3],
            now,
            Arc::new(adopt_check)
        )
        .expect("settle the name check on adoption"),
        AdoptionTurn::Object(BlobAdoptionOutcome::Named),
    );
    let end_state = reader.query_row(
        "SELECT count(*),count(unreferenced_since),(SELECT count(*) FROM intents WHERE done_at IS NULL)
         FROM blobs",
        [],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)),
    ).expect("read the retained names");
    assert_eq!(end_state, (2, 0, 0));
    assert!(hashes.iter().all(|hash| disk.get(hash).is_ok()));
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn an_incomplete_check_changes_nothing_more() {
    use crate::blob::{BlobError, DiskBlobStore};
    use crate::sqlite::blob_delete::sweep::GRACE_MS;
    use crate::sqlite::{BlobRetirement, DeletionExclusion, Lane, SqliteStorage, StorageOptions};
    use orch_core::store::{Caller, Principal};

    let (_root, data) = fixture();
    let data = Arc::new(data);
    let disk = DiskBlobStore::open(data.root()).expect("open invented files");
    let later = disk
        .put(b"file behind the committed window")
        .expect("publish invented file");
    let db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open invented setup");
    db.execute(
        "INSERT INTO blobs
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4096)
         SELECT 'p',printf('%064x',i),1,'disk',0,NULL FROM n",
        [],
    )
    .expect("create one full window");
    assert_eq!(
        register(&db, "p", b"file behind the committed window"),
        4097
    );

    let owner = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    run_rows(&db, "stable-old-run", 10_000, "{}");
    let fail_read = Arc::new(AtomicBool::new(false));
    let reader_fault = Arc::clone(&fail_read);
    let storage = SqliteStorage::open(
        Arc::clone(&data),
        StorageOptions {
            reader_progress: Some(Box::new(move || reader_fault.swap(false, Ordering::SeqCst))),
            ..StorageOptions::default()
        },
    )
    .expect("open invented storage");
    let page = |storage: &SqliteStorage, cursor: Option<String>, now| {
        let caller = owner.clone();
        let storage = storage.clone();
        async move {
            loop {
                let reply = storage
                    .retire_blob_page(
                        caller.clone(),
                        DeletionExclusion::default(),
                        cursor.clone(),
                        now,
                    )
                    .await?;
                if reply != BlobRetirement::Checking {
                    return Ok::<_, orch_core::store::StoreError>(reply);
                }
                tokio::task::yield_now().await;
            }
        }
    };
    let marks = || {
        db.query_row(
            "SELECT count(unreferenced_since),
                (SELECT unreferenced_since FROM blobs WHERE rowid=4097),
                (SELECT count(*) FROM intents) FROM blobs",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .expect("read durable marks and intents")
    };

    let mut cursor = None;
    for _ in 0..32 {
        let BlobRetirement::Page {
            retired: 0,
            next: Some(next),
        } = page(&storage, cursor, 1)
            .await
            .expect("commit a page of the first window")
        else {
            panic!("the first window has more committed rows");
        };
        cursor = Some(next);
    }
    assert_eq!(marks(), (4096, None, 0));

    storage.refuse_next_blob_naming_index_for_test();
    assert_eq!(
        page(&storage, cursor.clone(), 1)
            .await
            .expect("refuse the allocation"),
        BlobRetirement::Deferred
    );
    assert_eq!(marks(), (4096, None, 0));
    assert!(disk.get(&later).is_ok());

    let writer = storage.blob_maintenance_writer();
    writer
        .submit(Lane::Maintenance, None, |tx| {
            tx.execute(
                "INSERT INTO run_events VALUES('p','damaged',0,0,'output','[\"invalid\"]')",
                [],
            )?;
            Ok(())
        })
        .expect("admit a malformed fixture row")
        .wait()
        .expect("commit the damage");
    assert!(page(&storage, cursor.clone(), 1).await.is_err());
    assert_eq!(marks(), (4096, None, 0));
    assert!(disk.get(&later).is_ok());
    writer
        .submit(Lane::Maintenance, None, |tx| {
            tx.execute("DELETE FROM run_events WHERE run_id='damaged'", [])?;
            Ok(())
        })
        .expect("admit the fixture repair")
        .wait()
        .expect("repair the fixture");
    let begin = |storage: &SqliteStorage, cursor: Option<String>| {
        let owner = owner.clone();
        let storage = storage.clone();
        async move {
            storage
                .retire_blob_page(owner, DeletionExclusion::default(), cursor, 1)
                .await
        }
    };

    assert_eq!(
        begin(&storage, cursor.clone())
            .await
            .expect("start the read-error case"),
        BlobRetirement::Checking
    );
    fail_read.store(true, Ordering::SeqCst);
    assert!(page(&storage, cursor.clone(), 1).await.is_err());
    assert!(!fail_read.load(Ordering::SeqCst));
    assert_eq!(marks(), (4096, None, 0));
    assert!(disk.get(&later).is_ok());

    assert_eq!(
        begin(&storage, cursor.clone())
            .await
            .expect("start the foreign-commit case"),
        BlobRetirement::Checking
    );
    storage.finish_retirement_observation_for_test().await;
    db.execute(
        "INSERT INTO run_events VALUES('p','foreign-commit',0,0,'output','{}')",
        [],
    )
    .expect("commit from a different connection");
    assert_eq!(
        page(&storage, cursor.clone(), 1)
            .await
            .expect("refuse the stale check"),
        BlobRetirement::Deferred
    );
    assert_eq!(marks(), (4096, None, 0));
    assert!(disk.get(&later).is_ok());

    assert_eq!(
        begin(&storage, cursor.clone())
            .await
            .expect("start the interrupted life"),
        BlobRetirement::Checking
    );
    storage.finish_retirement_observation_for_test().await;
    storage.close().await.expect("stop before the acting turn");
    assert_eq!(marks(), (4096, None, 0));
    assert!(disk.get(&later).is_ok());

    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("reopen after stopping before acting");
    assert_eq!(
        page(&storage, cursor.clone(), 1)
            .await
            .expect("finish the same range after repairs"),
        BlobRetirement::Page {
            retired: 0,
            next: None
        },
    );
    assert_eq!(marks(), (4097, Some(1), 0));
    assert!(disk.get(&later).is_ok());
    let now = 1 + GRACE_MS;
    assert_eq!(
        page(&storage, cursor, now)
            .await
            .expect("retire the cured range after its full grace"),
        BlobRetirement::Page {
            retired: 1,
            next: None
        }
    );
    assert_eq!(marks(), (4096, None, 1));
    assert!(disk.get(&later).is_ok());
    let through = storage
        .highest_pending_intent(owner.clone())
        .await
        .expect("read the proven retirement")
        .expect("there is one pending removal");
    loop {
        let answer = storage
            .replay_pending_blob_page(owner.clone(), 0, through, now)
            .await
            .expect("replay the cured candidate");
        if !answer.checking {
            assert_eq!(answer.settled, 1);
            assert!(!answer.incomplete);
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(matches!(disk.get(&later), Err(BlobError::NotFound(_))));
    storage.close().await.expect("close invented storage");
}

#[test]
fn window_capacity_is_constant_for_generated_store_sizes() {
    use std::mem::size_of;
    let mut sizes = None;
    for (registrations, high_only) in [
        (4_097, false),
        (100_000, false),
        (1_000_000, false),
        (1, true),
    ] {
        let (_root, data) = fixture();
        let mut db = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open invented capacity fixture");
        let offset = if high_only { (1_i64 << 40) - 1 } else { 0 };
        db.execute(
            "INSERT INTO blobs(rowid,project_id,sha256,size,storage_location,created_at)
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             SELECT ?2+i,'p',printf('%064x',i),1,'disk',0 FROM n",
            params![registrations, offset],
        )
        .expect("create invented registrations");
        let tx = db.transaction().expect("pin the generated store");
        let Pick::Window { candidates, .. } =
            pick(&tx, "p", None, WINDOW).expect("pick a generated window")
        else {
            panic!("each generated store must select a window");
        };
        let ends = Ends::sample(&tx)
            .expect("sample the generated naming ends")
            .expect("ends under the ceiling");
        let rows = Arc::new(candidates);
        let retirement =
            Check::new(ends, Arc::clone(&rows)).expect("allocate the retirement index");
        let deletion = Check::new(ends, Arc::clone(&rows)).expect("allocate the deletion index");
        let mut hashes = Vec::new();
        hashes
            .try_reserve_exact(WINDOW)
            .expect("reserve the adoption hashes");
        hashes.extend(rows.iter().map(|row| row.hash));
        let adoption = Check::allocate(
            ends,
            Candidates::Adoption {
                hashes: Arc::new(hashes),
                start: 0,
            },
        )
        .expect("allocate the adoption index");

        let check_bytes = |check: &Check| {
            let candidates = match &check.candidates {
                Candidates::Rows(rows) => rows.capacity() * size_of::<Candidate>(),
                Candidates::Adoption { hashes, .. } => hashes.capacity() * size_of::<BlobHash>(),
            };
            size_of::<Check>() + candidates + check.by_hash.capacity() * size_of::<u16>()
        };
        let bytes = (
            check_bytes(&retirement) + size_of::<Note>(),
            check_bytes(&deletion),
            check_bytes(&adoption),
        );
        eprintln!(
            "registrations={registrations} high_only={high_only} naming_buffer_bytes={bytes:?}"
        );
        assert_eq!(*sizes.get_or_insert(bytes), bytes);
        assert!(bytes.0 + bytes.1 + bytes.2 < 512 * 1024);
    }
}

#[tokio::test]
#[ignore = "release measurement on generated naming traffic"]
async fn generated_naming_rates_with_hook_and_snapshot_renewals() {
    use crate::sqlite::{Lane, SqliteStorage, StorageOptions};
    use std::time::Instant;

    const RUNS: usize = 33_000;
    const ROWS_PER_RUN: usize = 10;
    const BATCH: usize = 100;
    const RENEW_STEPS: u64 = 32_768;
    let raw = RUNS * ROWS_PER_RUN;
    let work = raw + RUNS;

    for mode in ["no-hook", "idle", "note"] {
        let (_root, data) = fixture();
        let data = Arc::new(data);
        let mut options = StorageOptions::default();
        if mode == "no-hook" {
            options.writer_setup = Some(Box::new(|db| {
                db.update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
                    .expect("remove the hook on the invented baseline connection");
            }));
        }
        let storage =
            SqliteStorage::open(Arc::clone(&data), options).expect("open the generated store");
        let writer = storage.blob_maintenance_writer();
        let candidates = Arc::new(
            (0_u64..WINDOW as u64)
                .map(|i| Candidate {
                    id: i as i64 + 1,
                    hash: BlobHash::of(&i.to_be_bytes()),
                })
                .collect(),
        );
        let note = (mode == "note").then(|| Arc::new(Note::new(Arc::clone(&candidates))));
        if let Some(note) = &note {
            writer
                .begin_blob_names(Some(Arc::clone(note)))
                .expect("admit the generated note")
                .wait()
                .expect("activate the generated note")
                .expect("bounds below the ceiling");
        }

        let begin = Instant::now();
        for chunk in (0..RUNS).step_by(BATCH) {
            writer
                .submit(Lane::Maintenance, None, move |tx| {
                    let mut run_sql = tx.prepare_cached(
                        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
                     VALUES('p',?1,'task','agent','done',1)",
                    )?;
                    let mut event_sql = tx
                        .prepare_cached("INSERT INTO run_events VALUES('p',?1,?2,0,'output',?3)")?;
                    for run in chunk..chunk + BATCH {
                        let id =
                            format!("generated-{:08x}", (run as u32).wrapping_mul(2_654_435_761));
                        rusqlite::Statement::execute(&mut run_sql, [&id])?;
                        for seq in 0..ROWS_PER_RUN {
                            let payload = if run < 30_000 && seq < 2 {
                                let token = (run * 2 + seq) as u64;
                                let hash = BlobHash::of(&token.to_be_bytes());
                                BlobReferences::register_published(tx, "p", &hash, 8, 1)
                                    .expect("register the generated external payload");
                                serde_json::json!(["orch.event.blob.v1", hash.to_string()])
                                    .to_string()
                            } else {
                                "{}".to_owned()
                            };
                            rusqlite::Statement::execute(
                                &mut event_sql,
                                params![id, seq as i64, payload],
                            )?;
                        }
                    }
                    Ok(())
                })
                .expect("admit generated ordinary writes")
                .wait()
                .expect("commit the generated writes");
        }
        let write = begin.elapsed().as_secs_f64();

        let ends = writer
            .begin_blob_names(None)
            .expect("admit the observing start")
            .wait()
            .expect("sample generated naming bounds")
            .expect("bounds below the ceiling");
        let mut check =
            Check::new(ends, Arc::clone(&candidates)).expect("allocate the generated check");
        let mut reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open generated observer");
        let mut renewals = 0;
        let begin = Instant::now();
        loop {
            check.expire_after = Some(check.old + check.late + RENEW_STEPS);
            let snapshot = reader.transaction().expect("pin one generated snapshot");
            match check.read(&snapshot) {
                Ok(()) => break,
                Err(SqliteError::SnapshotExpired) => renewals += 1,
                Err(error) => panic!("unplanned generated scan failure: {error}"),
            }
        }
        let read = begin.elapsed().as_secs_f64();
        assert_eq!(check.old + check.late, work as u64);
        assert_eq!(renewals, work as u64 / RENEW_STEPS);
        eprintln!(
            "mode={mode} rows={raw} steps={work} forced_renewals={renewals} read_seconds={read:.6} read_steps_per_second={:.1} read_rows_per_second={:.1} write_seconds={write:.6} write_steps_per_second={:.1} write_rows_per_second={:.1}",
            work as f64 / read,
            raw as f64 / read,
            work as f64 / write,
            raw as f64 / write,
        );
        drop(note);
        storage.close().await.expect("close the generated store");
    }
}
