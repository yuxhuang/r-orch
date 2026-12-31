//! SR-2: a database-only restore brings back a copy with a pending
//! `blob.delete` and no registration, while the database that it sets aside
//! names those bytes again. The full restore of the same copy is the control.
//! Invented data only; storage, backup, staging, swap and finish are the real
//! ones.
use super::super::{
    finish::finish,
    marker::Confirmation,
    swap::{Record, swap},
};
use super::*;
use crate::{
    blob::{BlobAdoption, BlobAdoptionOutcome, BlobAdoptionPass, BlobError},
    sqlite::{BlobDeleteOutcome, BlobRetirement, submit_blob_delete, test_support},
};

const DAY_MS: i64 = 86_400_000;
/// When the live state lived. Every file written here is by then older than the
/// seven days that adoption asks for.
const LIVED_MS: i64 = 3_000_000_000_000;
/// The restore, so long after that a kept mark is past its grace.
const RESTORED_MS: i64 = 4_000_000_000_000;

/// Retired before the copy, its deletion pending, and named again afterwards.
const NAMED_AGAIN: &[u8] = b"retired before the copy and named again after it";
/// Registered in the copy, with the mark that it had then.
const MARKED: &[u8] = b"registered and marked when the copy was made";

/// Every registration with its mark, and whether `intent` is pending.
type Rows = (Vec<(String, Option<i64>)>, bool);

struct Named {
    fixture: Fixture,
    again: BlobHash,
    marked: BlobHash,
    /// The deletion of `again` that the copy holds.
    intent: u64,
}

fn open(data: &Arc<DataDir>) -> SqliteStorage {
    let options = StorageOptions {
        unbounded_read_admission: true,
        ..StorageOptions::default()
    };
    test_support::open(Arc::clone(data), options)
        .expect("open the invented project")
        .0
}

async fn adopt(storage: &SqliteStorage, now: i64) -> Vec<BlobAdoptionOutcome> {
    let mut pass = BlobAdoptionPass::default();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut outcomes = Vec::new();
        loop {
            match storage
                .adopt_blob_step(caller("p"), &mut pass, now)
                .await
                .expect("adoption step")
            {
                BlobAdoption::Page { .. } => {}
                BlobAdoption::Checking => tokio::task::yield_now().await,
                BlobAdoption::Object(outcome) => outcomes.push(outcome),
                BlobAdoption::Complete { .. } => return outcomes,
            }
        }
    })
    .await
    .expect("adoption completes")
}

/// The number that one page of the whole listing retires at `now`.
async fn retire(storage: &SqliteStorage, now: i64) -> usize {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match storage
                .retire_blob_page(caller("p"), DeletionExclusion::default(), None, now)
                .await
                .expect("retirement step")
            {
                BlobRetirement::Checking => tokio::task::yield_now().await,
                BlobRetirement::Page {
                    retired,
                    next: None,
                } => return retired,
                other => panic!("one page holds the invented registrations: {other:?}"),
            }
        }
    })
    .await
    .expect("retirement completes")
}

/// The rows scanned and settled by the walk of the pending deletions up to
/// `through`.
async fn replay(storage: &SqliteStorage, through: u64, now: i64) -> (usize, usize) {
    let page = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let page = storage
                .replay_pending_blob_page(caller("p"), 0, through, now)
                .await
                .expect("replay step");
            if !page.checking {
                return page;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("replay completes");
    assert!(!page.incomplete);
    assert_eq!((page.deferred, page.refused, page.unconfirmed), (0, 0, 0));
    assert_eq!(page.next, None);
    (page.scanned, page.settled)
}

fn object(root: &Path, hash: &BlobHash) -> PathBuf {
    let hash = hash.to_string();
    root.join("blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(&hash)
}

/// The bytes at `hash` below `root`, and which file holds them.
fn held(root: &Path, hash: &BlobHash) -> (u64, Vec<u8>) {
    let path = object(root, hash);
    let inode = fs::metadata(&path).expect("the object stands").ino();
    (inode, fs::read(path).expect("read the object"))
}

fn rows(database: &Path, intent: u64) -> Rows {
    let conn = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open the database for inspection");
    let registrations = conn
        .prepare("SELECT sha256, unreferenced_since FROM blobs ORDER BY sha256")
        .expect("prepare the registrations")
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("read the registrations")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("decode the registrations");
    let pending = conn
        .query_row(
            "SELECT done_at IS NULL FROM intents WHERE id=?1 AND kind='blob.delete'",
            [intent as i64],
            |row| row.get(0),
        )
        .expect("the deletion intent");
    (registrations, pending)
}

impl Named {
    /// An object is adopted and retired, so its deletion is pending with no
    /// registration. A second one is adopted and marked. A full backup is
    /// taken, and then a task attaches the first object's bytes again.
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("create a private synthetic root");
        orch_core::test_support::assert_hermetic(temp.path());
        let data = Arc::new(acquire(&temp.path().join("data")));
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open a synthetic database");
        migrate(&data, &mut conn).expect("initialize the synthetic database");
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .expect("seed the invented project");
        drop(conn);
        let disk = DiskBlobStore::open(data.root()).expect("open synthetic object store");

        let storage = open(&data);
        let again = disk.put(NAMED_AGAIN).expect("publish invented bytes");
        assert_eq!(
            adopt(&storage, LIVED_MS).await,
            [BlobAdoptionOutcome::Adopted]
        );
        assert_eq!(retire(&storage, LIVED_MS).await, 0);
        let marked = disk.put(MARKED).expect("publish invented bytes");
        assert_eq!(
            adopt(&storage, LIVED_MS).await,
            [BlobAdoptionOutcome::Adopted]
        );
        assert_eq!(retire(&storage, LIVED_MS + 7 * DAY_MS).await, 1);
        let intent = storage
            .highest_pending_intent(caller("p"))
            .await
            .expect("read the pending intents")
            .expect("the retirement left an intent");
        storage.close().await.expect("close invented storage");

        let copy = backup::copy(
            &data,
            &DeletionExclusion::default(),
            "p",
            "synthetic-generation1",
        )
        .expect("a full backup");
        let backup = data
            .database_path()
            .with_file_name("backups")
            .join(&copy.directory);
        assert_eq!(
            rows(&backup.join("orch.db"), intent),
            (
                vec![(marked.to_string(), Some(LIVED_MS + 7 * DAY_MS))],
                true
            )
        );
        assert!(!object(&backup, &again).exists());

        let storage = open(&data);
        let files = storage
            .publish_attachments(
                caller("p"),
                vec![("named-again.bin".into(), NAMED_AGAIN.to_vec())],
                &DeletionExclusion::default(),
            )
            .expect("publish the attachment");
        let mut attach = storage.retained_write(caller("p"), Lane::Entities, None);
        let written = attach
            .attempt_attached(
                files,
                Box::new(|unit| {
                    let mut task = make_task();
                    task.id = "tsk_named".into();
                    task.attachments = Some(vec!["named-again.bin".into()]);
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(Some("tsk_named".into()))
                }),
            )
            .await
            .expect("the writer admits the task");
        written.result.expect("the task and its attachment commit");
        drop(attach);
        storage.close().await.expect("close invented storage");

        let files = copy
            .files
            .into_iter()
            .map(|file| (file.name, file.size, file.sha256))
            .collect();
        let fixture = Fixture {
            temp,
            data,
            backup,
            kind: Kind::Full,
            schema: SCHEMA_VERSION,
            files,
        };
        fixture.write_manifest("full");
        Self {
            fixture,
            again,
            marked,
            intent,
        }
    }

    /// The database of the full backup alone, as R124's copy holds it.
    fn keep_database_only(&mut self) {
        let fixture = &mut self.fixture;
        let dir = fixture.backup.with_file_name("pre-migration-synthetic");
        ConfinedDir::create(&dir).expect("create the database-only copy");
        fs::copy(fixture.backup.join("orch.db"), dir.join("orch.db")).expect("copy the database");
        let (size, hash) = measure(&dir.join("orch.db"));
        fixture.backup = dir;
        fixture.kind = Kind::DatabaseOnly;
        fixture.files = vec![("orch.db".into(), size, hash)];
        fixture.write_manifest("database_only");
    }

    /// Stage, swap and finish. Returns the directory of the replaced state.
    fn restore(&self) -> PathBuf {
        let fixture = &self.fixture;
        let backup = ConfinedDir::open(&fixture.backup).expect("open the backup");
        let files: Vec<_> = fixture
            .files
            .iter()
            .map(|(name, size, sha256)| Entry {
                name,
                size: *size,
                sha256,
            })
            .collect();
        let pre = Preconditions {
            backup: &backup,
            kind: fixture.kind,
            schema_version: fixture.schema as u32,
            files: &files,
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: true,
            space_checked: true,
            generations: Generations {
                replaced_file: 0,
                replaced_database: 0,
                backup: 0,
            },
            project_directory: None,
        };
        let staged = stage(&fixture.data, &pre, RESTORED_MS).expect("stage the copy");
        let record = Record {
            backup: "synthetic-backup",
            manifest_sha256: &measure(&fixture.backup.join("manifest.json")).1,
            destination_sha256: &"12".repeat(32),
            confirmation: Confirmation::Typed,
        };
        swap(&fixture.data, &pre, &record, &staged).expect("swap the staged state in");
        finish(&fixture.data).expect("finish the restore");
        fixture.root().join("backups").join(&staged.pre_restore)
    }

    /// The database that was set aside still registers and attaches `again`.
    fn assert_set_aside_names_again(&self, replaced: &Path) {
        let named = format!(
            "SELECT CAST(count(*) AS TEXT) FROM blobs b JOIN task_attachments a
             ON (a.project_id,a.sha256)=(b.project_id,b.sha256) WHERE b.sha256='{}'",
            self.again
        );
        assert_eq!(text(&replaced.join("orch.db"), &named), "1");
    }
}

#[tokio::test]
async fn database_only_restore_keeps_named_bytes_through_replay_and_a_new_grace() {
    let mut named = Named::new().await;
    named.keep_database_only();
    let root = named.fixture.root();
    let (again, marked, intent) = (named.again, named.marked, named.intent);
    let before = held(&root, &again);
    assert_eq!(before.1, NAMED_AGAIN);

    let replaced = named.restore();
    let live = named.fixture.data.database_path();
    named.assert_set_aside_names_again(&replaced);
    assert_eq!(held(&root, &again), before);

    // The walk of the pending deletions, then the performer itself, asked for
    // the intent that the copy held.
    let storage = open(&named.fixture.data);
    let walked = replay(&storage, intent, RESTORED_MS).await;
    let outcome = submit_blob_delete(&storage, caller("p"), intent, RESTORED_MS)
        .expect("submit the restored deletion")
        .wait()
        .expect("deletion outcome");
    // The same file: neither unlinked nor written again.
    assert_eq!(held(&root, &again), before);
    assert_eq!(walked, (0, 0));
    assert_eq!(outcome, BlobDeleteOutcome::AlreadyDone);
    // Settled, with the mark that the copy held gone.
    assert_eq!(
        rows(&live, intent),
        (vec![(marked.to_string(), None)], false)
    );

    assert_eq!(
        adopt(&storage, RESTORED_MS).await,
        [BlobAdoptionOutcome::Adopted]
    );
    for now in [RESTORED_MS, RESTORED_MS + 7 * DAY_MS - 1] {
        assert_eq!(retire(&storage, now).await, 0, "{now}");
        assert_eq!(held(&root, &again), before);
    }
    let marks = rows(&live, intent).0;
    assert_eq!(marks.len(), 2);
    assert!(
        marks.iter().all(|(_, since)| *since == Some(RESTORED_MS)),
        "{marks:?}"
    );

    // Eligible only now, and then the performer does unlink.
    let due = RESTORED_MS + 7 * DAY_MS;
    assert_eq!(retire(&storage, due).await, 2);
    let through = storage
        .highest_pending_intent(caller("p"))
        .await
        .expect("read the pending intents")
        .expect("the retirement left intents");
    assert_eq!(replay(&storage, through, due).await, (2, 2));
    assert!(!object(&root, &again).exists());
    assert!(!object(&root, &marked).exists());
    storage.close().await.expect("close invented storage");
    named.assert_set_aside_names_again(&replaced);
}

#[tokio::test]
async fn full_restore_of_the_same_copy_keeps_the_mark_and_the_pending_deletion() {
    let named = Named::new().await;
    let root = named.fixture.root();
    let (again, marked, intent) = (named.again, named.marked, named.intent);
    let before = held(&root, &again);

    let replaced = named.restore();
    let live = named.fixture.data.database_path();
    assert_eq!(
        rows(&live, intent),
        (
            vec![(marked.to_string(), Some(LIVED_MS + 7 * DAY_MS))],
            true
        )
    );
    // The bytes stay paired with the database that names them.
    named.assert_set_aside_names_again(&replaced);
    assert_eq!(held(&replaced, &again), before);
    assert!(!object(&root, &again).exists());

    let storage = open(&named.fixture.data);
    assert_eq!(replay(&storage, intent, RESTORED_MS).await, (1, 1));
    assert!(!rows(&live, intent).1);

    // The same moment at which the database-only restore retires nothing.
    assert_eq!(retire(&storage, RESTORED_MS).await, 1);
    let through = storage
        .highest_pending_intent(caller("p"))
        .await
        .expect("read the pending intents")
        .expect("the retirement left an intent");
    assert_eq!(replay(&storage, through, RESTORED_MS).await, (1, 1));
    let disk = DiskBlobStore::open(named.fixture.data.root()).expect("open the restored objects");
    assert!(matches!(disk.get(&marked), Err(BlobError::NotFound(_))));
    storage.close().await.expect("close invented storage");
    assert_eq!(held(&replaced, &again), before);
}
