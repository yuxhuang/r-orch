//! The attachment read of the SQLite store (issue 1091; spec R58, R59),
//! inactive until a reply is routed to it. One snapshot serves the project's
//! import mark, the task, the reference, its registration and the object. It is
//! a read of this store alone: the port and `ReadSnapshot` do not carry it.
//!
//! The task is checked for existence and not hydrated, so this read does not
//! see a damaged task. Damage of the attachment is an answer and latches
//! nothing: R140 does not name it. A native I/O fault on the object retires the
//! snapshot's reader, as for any stored object.

use super::*;
use crate::blob::{BlobError, BlobHash, MAX_BLOB_BYTES};
use crate::data_dir::confined::ConfinedError;
use rusqlite::{OptionalExtension, params};

/// What one snapshot holds under an attachment name of a task.
#[derive(Debug, PartialEq, Eq)]
pub enum AttachmentRead {
    /// The caller's project has no such task.
    NoTask,
    /// The task has no attachment of that name.
    Missing,
    /// The registered size is over [`MAX_BLOB_BYTES`]. No object was opened.
    TooLarge,
    /// The stored rows or bytes cannot be trusted. Never reported as absent.
    Damaged(AttachmentDamage),
    /// All the bytes, of the registered length and hash.
    Found(Vec<u8>),
}

/// Why a stored attachment gave no bytes. It holds no path, hash or content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachmentDamage {
    /// The reference or its blob registration is unreadable or absent.
    Registration,
    /// No regular file is stored under the registered hash.
    Object,
    /// The object's length is not the registered size.
    Size,
    /// The object's bytes do not hash to its name.
    Hash,
}

impl SqliteStorage {
    /// The attachment `name` of task `task` in the caller's project, from one
    /// snapshot. `name` is matched as data, never as a path. This checks no
    /// authority: the dispatcher has to have done that. A found result carries
    /// a permit for its bytes and encoding, which must follow it through delivery.
    pub async fn read_attachment(
        &self,
        caller: Caller,
        task: &str,
        name: &str,
    ) -> store::Result<(AttachmentRead, Option<OwnedSemaphorePermit>)> {
        self.read_attachment_at_pin(caller, task, name, std::future::ready(Ok(())))
            .await
    }

    /// Like [Self::read_attachment], with a handoff before attachment lookup.
    pub async fn read_attachment_at_pin(
        &self,
        caller: Caller,
        task: &str,
        name: &str,
        after_pin: impl std::future::Future<Output = store::Result<()>>,
    ) -> store::Result<(AttachmentRead, Option<OwnedSemaphorePermit>)> {
        self.snapshot_then(caller, after_pin)
            .await?
            .attachment_read(task, name)
            .await
    }
}

impl Snapshot {
    async fn attachment_read(
        &self,
        task: &str,
        name: &str,
    ) -> store::Result<(AttachmentRead, Option<OwnedSemaphorePermit>)> {
        let (task, name) = (task.to_owned(), name.to_owned());
        let abandoned = CancellationToken::new();
        let _abandon_on_drop = abandoned.clone().drop_guard();
        let expired = self.expired.clone();
        self.call(move |view| {
            let mut watch = EventReadWatch {
                expired: &expired,
                stopping: &view.shared.stopping,
                abandoned: &abandoned,
            };
            read(view, &task, &name, &mut watch)
        })
        .await
    }
}

fn read(
    view: &ReadView<'_, '_>,
    task: &str,
    name: &str,
    watch: &mut dyn array::Watch,
) -> Result<(AttachmentRead, Option<OwnedSemaphorePermit>)> {
    let project = &view.caller.project;
    // An unfinished import publishes no task, so it publishes no attachment.
    TaskSql {
        tx: view.tx,
        project,
        state: view.shared.state.clone(),
        source: FailureSource::Reader,
        disk: &view.shared.disk,
    }
    .ensure_visible()?;
    let exists: bool = view.tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND id=?2)",
        params![project, task],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok((AttachmentRead::NoTask, None));
    }
    // A damaged column is never copied out, however long it is.
    let row = view
        .tx
        .query_row(
            "SELECT CASE WHEN octet_length(a.sha256) = 64 THEN CAST(a.sha256 AS BLOB) END, b.size,
                    CASE WHEN octet_length(b.storage_location) = 4 THEN CAST(b.storage_location AS BLOB) END
               FROM task_attachments a
               LEFT JOIN blobs b ON b.project_id = a.project_id AND b.sha256 = a.sha256
              WHERE a.project_id = ?1 AND a.task_id = ?2 AND a.name = ?3",
            params![project, task, name],
            |row| {
                Ok((
                    row.get::<_, Option<Vec<u8>>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((hash, size, location)) = row else {
        return Ok((AttachmentRead::Missing, None));
    };
    let damaged = |damage| Ok((AttachmentRead::Damaged(damage), None));
    let hash = hash
        .as_deref()
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .and_then(|text| text.parse::<BlobHash>().ok());
    let size = size.and_then(|size| u64::try_from(size).ok());
    let (Some(hash), Some(size), Some(b"disk")) = (hash, size, location.as_deref()) else {
        return damaged(AttachmentDamage::Registration);
    };
    // Before the object is opened or its buffer allocated.
    if size > MAX_BLOB_BYTES {
        return Ok((AttachmentRead::TooLarge, None));
    }
    // Cover the raw bytes plus base64, then the base64 and moving JSON
    // buffers. Fixed name escaping and one in-flight frame fit the workspace.
    let charge = reserve(&REPLY_BYTES, REPLY_WORKSPACE + 4 * (size.div_ceil(3) * 4))?;
    let mut stopped = false;
    let bytes = view.shared.disk.read_registered(&hash, size, &mut || {
        stopped |= !watch.keep_going();
        !stopped
    });
    match bytes {
        Ok(Some(bytes)) => Ok((AttachmentRead::Found(bytes), Some(charge))),
        // `call` turns this into `snapshot_expired` where that is why.
        Ok(None) if stopped => Err(SqliteError::Store(backend("attachment read stopped"))),
        Ok(None) => damaged(AttachmentDamage::Size),
        Err(BlobError::Corrupt(_)) => damaged(AttachmentDamage::Hash),
        Err(BlobError::Io(error) | BlobError::Confined(ConfinedError::Io(error))) => {
            Err(SqliteError::EntityAccess(error.kind()))
        }
        // No file, a link, or something that is not a regular file.
        Err(BlobError::NotFound(_) | BlobError::Confined(_)) => damaged(AttachmentDamage::Object),
        // The hash was parsed above.
        Err(BlobError::InvalidHash(_)) => damaged(AttachmentDamage::Registration),
        // The size was admitted above.
        Err(BlobError::TooLarge { .. }) => Ok((AttachmentRead::TooLarge, None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::DataDir;
    use crate::sqlite::{ConnectionRole, Synchronous, open_connection, test_data};
    use std::path::PathBuf;

    const LIMIT: usize = MAX_BLOB_BYTES as usize;

    fn caller(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: store::Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    struct Fixture {
        temp: tempfile::TempDir,
        data: Arc<DataDir>,
        storage: SqliteStorage,
    }

    impl Fixture {
        fn new() -> Self {
            let (temp, data) = test_data();
            let data = Arc::new(data);
            // A held snapshot must not reach the idle bound on a loaded host.
            let options = StorageOptions {
                snapshot_idle: Duration::from_secs(60),
                ..StorageOptions::default()
            };
            let storage = SqliteStorage::open(data.clone(), options).unwrap();
            Self {
                temp,
                data,
                storage,
            }
        }

        fn disk(&self) -> &DiskBlobStore {
            &self.storage.owner.shared.disk
        }

        /// A task row and nothing else of the task: no detail to hydrate it
        /// from.
        fn task(&self, project: &str, task: &str) {
            open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal)
                .unwrap()
                .execute(
                    "INSERT INTO tasks(project_id,id,title,description,status,priority,
                     attempts,max_attempts,position,created_by_kind,created_at,updated_at,revision)
                     VALUES (?1,?2,'synthetic','','todo',2,0,3,1,'owner',0,0,1)",
                    params![project, task],
                )
                .unwrap();
        }

        /// One reference and its registration, as the columns are given.
        fn register(&self, at: [&str; 3], hash: &str, size: i64, location: &str) {
            let [project, task, name] = at;
            let conn =
                open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO blobs VALUES (?1,?2,?3,?4,0,NULL)",
                params![project, hash, size, location],
            )
            .unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO task_attachments VALUES (?1,?2,?3,?4)",
                params![project, task, name, hash],
            )
            .unwrap();
        }

        fn store(&self, at: [&str; 3], bytes: &[u8]) -> BlobHash {
            let hash = self.disk().put(bytes).unwrap();
            self.register(at, &hash.to_string(), bytes.len() as i64, "disk");
            hash
        }

        fn object(&self, hash: &BlobHash) -> PathBuf {
            let text = hash.to_string();
            self.temp
                .path()
                .join("data/blobs/sha256")
                .join(&text[..2])
                .join(&text[2..4])
                .join(&text)
        }

        async fn read(&self, at: [&str; 3]) -> AttachmentRead {
            let [project, task, name] = at;
            self.storage
                .read_attachment(caller(project), task, name)
                .await
                .unwrap()
                .0
        }

        /// The operations on stored objects since the last call.
        fn accesses(&self) -> Vec<&'static str> {
            self.disk()
                .take_accesses()
                .iter()
                .map(|access| access.op)
                .collect()
        }
    }

    #[tokio::test]
    async fn an_attachment_is_read_only_under_its_own_project_task_and_name() {
        let fixture = Fixture::new();
        for (project, task) in [("p", "t"), ("p", "u"), ("q", "t")] {
            fixture.task(project, task);
        }
        fixture.store(["p", "t", "a.bin"], b"\x00\xffsynthetic");
        fixture.store(["q", "t", "a.bin"], b"other project");
        // A reference that no task stands behind.
        fixture.store(["p", "orphan", "a.bin"], b"orphan");
        assert_eq!(
            fixture.read(["p", "t", "a.bin"]).await,
            AttachmentRead::Found(b"\x00\xffsynthetic".to_vec())
        );
        assert_eq!(
            fixture.read(["q", "t", "a.bin"]).await,
            AttachmentRead::Found(b"other project".to_vec())
        );
        fixture.accesses();
        for at in [
            ["r", "t", "a.bin"],
            ["q", "u", "a.bin"],
            ["p", "T", "a.bin"],
            ["p", "orphan", "a.bin"],
        ] {
            assert_eq!(fixture.read(at).await, AttachmentRead::NoTask, "{at:?}");
        }
        for at in [
            ["p", "u", "a.bin"],
            ["p", "t", "A.bin"],
            ["p", "t", "a.bi"],
            ["p", "t", "%"],
        ] {
            assert_eq!(fixture.read(at).await, AttachmentRead::Missing, "{at:?}");
        }
        assert!(fixture.accesses().is_empty());
        fixture.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_task_is_checked_without_being_hydrated() {
        let fixture = Fixture::new();
        fixture.task("p", "t");
        fixture.store(["p", "t", "a"], b"synthetic");
        assert_eq!(
            fixture.read(["p", "t", "a"]).await,
            AttachmentRead::Found(b"synthetic".to_vec())
        );
        assert!(fixture.storage.failure_state().failure().is_none());
        // The control: a read that hydrates this task refuses it.
        let snapshot = fixture.storage.read(caller("p")).await.unwrap();
        assert!(snapshot.get(EntityKind::Task, "t").await.is_err());
        drop(snapshot);
        assert!(fixture.storage.failure_state().failure().is_some());
        fixture.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_found_attachment_keeps_its_charge_after_storage_closes() {
        let fixture = Fixture::new();
        fixture.task("p", "t");
        fixture.store(["p", "t", "a"], b"synthetic");
        let (read, charge) = fixture
            .storage
            .read_attachment(caller("p"), "t", "a")
            .await
            .unwrap();
        fixture.storage.close().await.unwrap();
        assert_eq!(read, AttachmentRead::Found(b"synthetic".to_vec()));
        assert!(charge.unwrap().num_permits() as u64 > REPLY_WORKSPACE);
    }

    #[tokio::test]
    async fn an_unfinished_import_serves_no_attachment() {
        let fixture = Fixture::new();
        fixture.task("p", "t");
        fixture.store(["p", "t", "a"], b"synthetic");
        open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute("INSERT INTO daemon_config VALUES('import:p','{}',1)", [])
            .unwrap();
        fixture.accesses();
        let read = fixture.storage.read_attachment(caller("p"), "t", "a").await;
        assert!(read.is_err());
        assert!(fixture.accesses().is_empty());
        fixture.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_limit_is_admitted_from_the_registration_before_any_object_is_opened() {
        let fixture = Fixture::new();
        fixture.task("p", "t");
        for length in [0, 1, LIMIT - 1, LIMIT] {
            let bytes = vec![b'x'; length];
            fixture.store(["p", "t", "a"], &bytes);
            // Not `assert_eq!`: a failure must not print the bytes.
            assert!(
                fixture.read(["p", "t", "a"]).await == AttachmentRead::Found(bytes),
                "{length}"
            );
        }
        let hash = BlobHash::of(b"never stored").to_string();
        for size in [LIMIT as i64 + 1, i64::MAX] {
            fixture.register(["p", "t", "over"], &hash, size, "disk");
            fixture.accesses();
            assert_eq!(
                fixture.read(["p", "t", "over"]).await,
                AttachmentRead::TooLarge,
                "{size}"
            );
            assert!(fixture.accesses().is_empty(), "{size}");
        }
        fixture.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_damaged_registration_opens_nothing_and_is_not_a_missing_attachment() {
        let fixture = Fixture::new();
        fixture.task("p", "t");
        let at = ["p", "t", "a"];
        let hash = BlobHash::of(b"synthetic").to_string();
        let damaged = AttachmentRead::Damaged(AttachmentDamage::Registration);
        for (hash, size, location) in [
            ("../../x", 9, "disk"),
            (hash.to_uppercase().as_str(), 9, "disk"),
            (hash.as_str(), -1, "disk"),
            (hash.as_str(), 9, "object"),
        ] {
            fixture.register(at, hash, size, location);
            assert_eq!(fixture.read(at).await, damaged, "{hash} {size} {location}");
        }
        fixture.register(at, &hash, 9, "disk");
        open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute("DELETE FROM blobs", [])
            .unwrap();
        assert_eq!(fixture.read(at).await, damaged);
        assert!(fixture.accesses().is_empty());
        fixture.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_damaged_object_is_told_apart_by_size_hash_and_absence() {
        let fixture = Fixture::new();
        fixture.task("p", "t");
        let at = ["p", "t", "a"];
        let hash = fixture.store(at, b"synthetic");
        let text = hash.to_string();
        fixture.accesses();
        for size in [8, 10] {
            fixture.register(at, &text, size, "disk");
            assert_eq!(
                fixture.read(at).await,
                AttachmentRead::Damaged(AttachmentDamage::Size),
                "{size}"
            );
            // The length of the open file decides; no byte is read.
            assert_eq!(fixture.accesses(), ["open", "stat"], "{size}");
        }
        fixture.register(at, &text, 9, "disk");
        let object = fixture.object(&hash);
        std::fs::write(&object, b"different").unwrap();
        assert_eq!(
            fixture.read(at).await,
            AttachmentRead::Damaged(AttachmentDamage::Hash)
        );
        let gone = AttachmentRead::Damaged(AttachmentDamage::Object);
        std::fs::remove_file(&object).unwrap();
        assert_eq!(fixture.read(at).await, gone);
        let outside = fixture.temp.path().join("outside");
        std::fs::write(&outside, b"synthetic").unwrap();
        std::os::unix::fs::symlink(&outside, &object).unwrap();
        assert_eq!(fixture.read(at).await, gone);
        assert!(fixture.storage.failure_state().failure().is_none());
        fixture.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn one_snapshot_serves_the_task_and_the_reference_and_an_expired_one_is_an_error() {
        let fixture = Fixture::new();
        let at = ["p", "t", "a"];
        let before_the_task = fixture.storage.snapshot(caller("p")).await.unwrap();
        fixture.task("p", "t");
        let before_the_reference = fixture.storage.snapshot(caller("p")).await.unwrap();
        fixture.store(at, b"synthetic");
        assert_eq!(
            before_the_task.attachment_read("t", "a").await.unwrap().0,
            AttachmentRead::NoTask
        );
        assert_eq!(
            before_the_reference
                .attachment_read("t", "a")
                .await
                .unwrap()
                .0,
            AttachmentRead::Missing
        );
        assert_eq!(
            fixture.read(at).await,
            AttachmentRead::Found(b"synthetic".to_vec())
        );
        before_the_task.expired.store(true, Ordering::SeqCst);
        let error = before_the_task.attachment_read("t", "a").await.unwrap_err();
        assert!(error.to_string().contains("snapshot_expired"), "{error}");
        drop((before_the_task, before_the_reference));
        fixture.storage.close().await.unwrap();
    }
}
