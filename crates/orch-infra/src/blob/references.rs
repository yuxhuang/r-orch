//! SQLite row linkage for T11. The caller supplies its project-scoped writer transaction.
//! No transaction is opened or committed here. A savepoint makes each operation atomic;
//! an outer rollback leaves only a harmless unreferenced file. Authorization belongs to
//! the dispatcher, and the active file backend is unchanged until T24.
use super::{BlobError, BlobHash, DiskBlobStore};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

#[derive(Debug, thiserror::Error)]
pub enum ReferenceError {
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error("missing {kind} in selected project")]
    MissingOwner { kind: &'static str },
    #[error("blob metadata is missing or disagrees with its bytes")]
    Metadata,
    #[error("prompt blob is not UTF-8")]
    PromptEncoding,
}
type Result<T> = std::result::Result<T, ReferenceError>;

/// A project's references to a daemon-wide content-addressed disk store.
/// `project` must come from the caller context, never from an entity payload.
/// Run prompts belong to the native run create/update and hydration path, which
/// keeps the detail, `/prompt` chunks, whole-content hash and revision together.
/// The former independent prompt writer and single-object reader are unavailable:
///
/// ```compile_fail,E0599
/// use orch_infra::blob::BlobReferences;
/// fn independent_writer(refs: &BlobReferences<'_>, tx: &mut rusqlite::Transaction<'_>) {
///     refs.store_prompt(tx, "run", "prompt", 0).unwrap();
/// }
/// ```
///
/// ```compile_fail,E0599
/// use orch_infra::blob::BlobReferences;
/// fn single_object_reader(refs: &BlobReferences<'_>, conn: &rusqlite::Connection) {
///     refs.load_prompt(conn, "run").unwrap();
/// }
/// ```
pub struct BlobReferences<'a> {
    disk: &'a DiskBlobStore,
    project: &'a str,
}
impl<'a> BlobReferences<'a> {
    pub fn new(disk: &'a DiskBlobStore, project: &'a str) -> Self {
        Self { disk, project }
    }

    /// The display name is bound as data and is never used for filesystem access.
    /// Replacing an attachment is atomic with its blob registration.
    pub fn store_attachment(
        &self,
        tx: &mut Transaction<'_>,
        task: &str,
        name: &str,
        bytes: &[u8],
        now: i64,
    ) -> Result<BlobHash> {
        let sp = tx.savepoint()?;
        if !sp.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND id=?2)",
            params![self.project, task],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(ReferenceError::MissingOwner { kind: "task" });
        }
        let hash = self.register(&sp, bytes, now)?;
        sp.execute("INSERT INTO task_attachments (project_id,task_id,name,sha256) VALUES (?1,?2,?3,?4) ON CONFLICT(project_id,task_id,name) DO UPDATE SET sha256=excluded.sha256", params![self.project,task,name,hash.to_string()])?;
        sp.commit()?;
        Ok(hash)
    }

    fn register(&self, conn: &Connection, bytes: &[u8], now: i64) -> Result<BlobHash> {
        let size = i64::try_from(bytes.len()).map_err(|_| ReferenceError::Metadata)?;
        // No row may name bytes until put has completed its sync and publication.
        let hash = self.disk.put(bytes)?;
        Self::register_published(conn, self.project, &hash, size, now)?;
        Ok(hash)
    }

    /// Register disk bytes the caller has already durably published.
    /// `project` must be authorized by the caller. `conn` is its existing transaction
    /// or savepoint; this helper neither opens nor commits one and performs no disk I/O.
    /// The caller checks the byte length fits `i64` before supplying `size`.
    pub(crate) fn register_published(
        conn: &Connection,
        project: &str,
        hash: &BlobHash,
        size: i64,
        now: i64,
    ) -> Result<()> {
        if size < 0 {
            return Err(ReferenceError::Metadata);
        }
        let changed = conn.execute("INSERT INTO blobs (project_id,sha256,size,storage_location,created_at,unreferenced_since) VALUES (?1,?2,?3,'disk',?4,NULL) ON CONFLICT(project_id,sha256) DO UPDATE SET unreferenced_since=NULL WHERE blobs.size=excluded.size AND blobs.storage_location=excluded.storage_location", params![project,hash.to_string(),size,now])?;
        if changed != 1 {
            return Err(ReferenceError::Metadata);
        }
        Ok(())
    }

    pub fn load_attachment(
        &self,
        conn: &Connection,
        task: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>> {
        let hash: Option<String> = conn.query_row("SELECT sha256 FROM task_attachments WHERE project_id=?1 AND task_id=?2 AND name=?3", params![self.project,task,name], |r| r.get(0)).optional()?;
        hash.map(|h| self.read(conn, &h)).transpose()
    }

    /// Import-only comparison; the general whole-object API is unchanged.
    pub(crate) fn matches_attachment(
        &self,
        conn: &Connection,
        task: &str,
        name: &str,
        expected: &[u8],
    ) -> Result<bool> {
        let hash: Option<String> = conn.query_row(
            "SELECT sha256 FROM task_attachments WHERE project_id=?1 AND task_id=?2 AND name=?3",
            params![self.project, task, name], |r| r.get(0),
        ).optional()?;
        let Some(text) = hash else {
            return Ok(false);
        };
        let hash: BlobHash = text.parse().map_err(BlobError::from)?;
        let meta: Option<(i64, String)> = conn
            .query_row(
                "SELECT size,storage_location FROM blobs WHERE project_id=?1 AND sha256=?2",
                params![self.project, text],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((size, location)) = meta else {
            return Err(ReferenceError::Metadata);
        };
        if size < 0 || location != "disk" {
            return Err(ReferenceError::Metadata);
        }
        // On success the saved length equals expected, so this also validates registration.
        let (equal, seen) = self.disk.matches(&hash, expected)?;
        if size as u64 != seen {
            return Err(ReferenceError::Metadata);
        }
        Ok(equal)
    }

    fn read(&self, conn: &Connection, text: &str) -> Result<Vec<u8>> {
        // Parse even when the database row was imported or tampered with.
        let hash: BlobHash = text.parse().map_err(BlobError::from)?;
        let meta: Option<(i64, String)> = conn
            .query_row(
                "SELECT size,storage_location FROM blobs WHERE project_id=?1 AND sha256=?2",
                params![self.project, text],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((size, location)) = meta else {
            return Err(ReferenceError::Metadata);
        };
        if size < 0 || location != "disk" {
            return Err(ReferenceError::Metadata);
        }
        let bytes = self.disk.get(&hash)?;
        if bytes.len() as u64 != size as u64 {
            return Err(ReferenceError::Metadata);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::sqlite::{ConnectionRole, Synchronous, migrations::migrate, open_connection};

    fn with_database(test: impl FnOnce(&mut crate::sqlite::ConnectionHandle<'_>)) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "test".into(),
            },
        )
        .unwrap();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        // No disk blob store is opened: the helper needs only the caller's SQL context.
        test(&mut conn);
        for directory in ["data/blobs/sha256", "data/blobs/tmp"] {
            assert_eq!(
                std::fs::read_dir(root.path().join(directory))
                    .unwrap()
                    .count(),
                0
            );
        }
    }

    type Row = (String, String, i64, String, i64, Option<i64>);
    fn rows(conn: &Connection) -> Vec<Row> {
        conn.prepare("SELECT project_id,sha256,size,storage_location,created_at,unreferenced_since FROM blobs ORDER BY project_id,sha256")
            .unwrap().query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)))
            .unwrap().collect::<rusqlite::Result<_>>().unwrap()
    }

    #[test]
    fn published_row_insert_and_reuse_preserve_creation_and_clear_mark() {
        with_database(|conn| {
            let tx = conn.transaction().unwrap();
            let hash = BlobHash::of(b"synthetic published bytes");
            assert!(rows(&tx).is_empty());
            BlobReferences::register_published(&tx, "p", &hash, 25, 123).unwrap();
            assert_eq!(
                rows(&tx),
                vec![("p".into(), hash.to_string(), 25, "disk".into(), 123, None)]
            );
            tx.execute("UPDATE blobs SET unreferenced_since=456", [])
                .unwrap();
            BlobReferences::register_published(&tx, "p", &hash, 25, 789).unwrap();
            assert_eq!(
                rows(&tx),
                vec![("p".into(), hash.to_string(), 25, "disk".into(), 123, None)]
            );
            tx.commit().unwrap();
            assert_eq!(rows(conn).len(), 1);
        });
    }

    #[test]
    fn published_row_conflicts_refuse_without_modifying_metadata() {
        with_database(|conn| {
            for (size, location) in [(24, "disk"), (25, "object")] {
                let tx = conn.transaction().unwrap();
                let hash = BlobHash::of(b"synthetic published bytes");
                tx.execute(
                    "INSERT INTO blobs VALUES ('p',?1,?2,?3,123,456)",
                    params![hash.to_string(), size, location],
                )
                .unwrap();
                let before = rows(&tx);
                assert!(matches!(
                    BlobReferences::register_published(&tx, "p", &hash, 25, 789),
                    Err(ReferenceError::Metadata)
                ));
                assert_eq!(rows(&tx), before);
                // Committing a caught refusal must not hide any mutation.
                tx.commit().unwrap();
                assert_eq!(rows(conn), before);
                conn.execute("DELETE FROM blobs", []).unwrap();
            }
        });
    }

    #[test]
    fn published_rows_and_reuse_obey_outer_rollback_after_savepoint_commit() {
        with_database(|conn| {
            let hash = BlobHash::of(b"existing");
            let new_hash = BlobHash::of(b"new");
            conn.execute(
                "INSERT INTO blobs VALUES ('p',?1,8,'disk',123,456)",
                [hash.to_string()],
            )
            .unwrap();
            let before = rows(conn);
            let mut tx = conn.transaction().unwrap();
            let sp = tx.savepoint().unwrap();
            BlobReferences::register_published(&sp, "p", &hash, 8, 789).unwrap();
            BlobReferences::register_published(&sp, "p", &new_hash, 3, 789).unwrap();
            assert_eq!(rows(&sp).len(), 2);
            assert!(rows(&sp).iter().all(|r| r.5.is_none()));
            sp.commit().unwrap();
            tx.rollback().unwrap();
            assert_eq!(rows(conn), before);
        });
    }

    #[test]
    fn published_rows_are_isolated_by_authorized_project() {
        with_database(|conn| {
            let tx = conn.transaction().unwrap();
            let hash = BlobHash::of(b"same hash");
            tx.execute(
                "INSERT INTO blobs VALUES ('other',?1,99,'object',111,222)",
                [hash.to_string()],
            )
            .unwrap();
            let other = rows(&tx)[0].clone();
            BlobReferences::register_published(&tx, "p", &hash, 9, 333).unwrap();
            assert_eq!(
                rows(&tx),
                vec![
                    other.clone(),
                    ("p".into(), hash.to_string(), 9, "disk".into(), 333, None)
                ]
            );
            tx.execute(
                "UPDATE blobs SET unreferenced_since=444 WHERE project_id='p'",
                [],
            )
            .unwrap();
            BlobReferences::register_published(&tx, "p", &hash, 9, 555).unwrap();
            assert_eq!(rows(&tx)[0], other);
            assert_eq!(rows(&tx)[1].4, 333);
            assert_eq!(rows(&tx)[1].5, None);
        });
    }

    #[test]
    fn published_row_negative_length_refuses_without_a_write() {
        with_database(|conn| {
            let tx = conn.transaction().unwrap();
            let hash = BlobHash::of(b"");
            assert!(matches!(
                BlobReferences::register_published(&tx, "p", &hash, -1, 123),
                Err(ReferenceError::Metadata)
            ));
            assert!(rows(&tx).is_empty());
            BlobReferences::register_published(&tx, "p", &hash, 0, 123).unwrap();
            let before = rows(&tx);
            assert!(matches!(
                BlobReferences::register_published(&tx, "p", &hash, -1, 456),
                Err(ReferenceError::Metadata)
            ));
            assert_eq!(rows(&tx), before);
        });
    }

    #[tokio::test]
    async fn another_projects_prompt_alone_keeps_blob_until_fresh_grace() {
        use crate::sqlite::{BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions};
        use orch_core::store::{Caller, Principal};
        use std::{sync::Arc, time::Duration};

        const GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
        let bytes = b"invented shared prompt";
        let root = tempfile::tempdir().expect("create an invented data directory");
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "test".into(),
                },
            )
            .expect("lock invented storage"),
        );
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open invented database");
        migrate(&data, &mut conn).expect("migrate invented database");
        let disk = DiskBlobStore::open(data.root()).expect("open invented objects");
        let mut tx = conn.transaction().expect("start fixture transaction");
        tx.execute(
            "INSERT INTO projects VALUES ('p','p','owner','active',0,1),
                                         ('q','q','other','active',0,1)",
            [],
        )
        .expect("seed both invented projects");
        tx.execute(
            "INSERT INTO tasks(project_id,id,title,description,status,priority,
             attempts,max_attempts,position,created_by_kind,created_at,updated_at,revision)
             VALUES ('p','task','invented','','todo',2,0,3,1,'owner',0,0,1)",
            [],
        )
        .expect("seed the attachment owner");
        let hash = BlobReferences::new(&disk, "p")
            .store_attachment(&mut tx, "task", "prompt", bytes, 1)
            .expect("publish and register the shared bytes in p");
        // Seed only the legacy prompt projection in q. No registration or chunk in q
        // can carry the keep decision independently of this prompt field.
        tx.execute(
            "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision,prompt_sha256)
             VALUES ('q','run','task','agent','done',1,?1)",
            [hash.to_string()],
        )
        .expect("name the same bytes from q");
        tx.commit().expect("commit the two names");
        assert_eq!(
            conn.execute("DELETE FROM task_attachments WHERE project_id='p'", [])
                .expect("remove the original attachment"),
            1
        );
        conn.execute(
            "UPDATE blobs SET unreferenced_since=1 WHERE project_id='p' AND sha256=?1",
            [hash.to_string()],
        )
        .expect("seed an old mark for the sweep to recheck against the remaining name");
        drop(conn);

        let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("open storage for sweep");
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let sweep = |now| {
            let storage = &storage;
            let caller = caller.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(20), async {
                    loop {
                        let page = storage
                            .retire_blob_page(
                                caller.clone(),
                                DeletionExclusion::default(),
                                None,
                                now,
                            )
                            .await
                            .expect("sweep the attachment project's registrations");
                        if page != BlobRetirement::Checking {
                            break page;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("finish the naming walk")
            }
        };
        let page = |retired| BlobRetirement::Page {
            retired,
            next: None,
        };
        let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("read committed sweep state");
        let observed_at = GRACE_MS + 1;
        assert_eq!(sweep(observed_at).await, page(0));
        assert_eq!(
            rows(&reader),
            [(
                "p".into(),
                hash.to_string(),
                bytes.len() as i64,
                "disk".into(),
                1,
                None
            )]
        );
        assert_eq!(disk.get(&hash).expect("the prompt keeps the bytes"), bytes);

        // Repeat the same sweep after changing just the prompt; keep the run and registration.
        {
            let control = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open the prompt-only fixture control");
            assert_eq!(
                control
                    .execute(
                        "UPDATE runs SET prompt_sha256=NULL WHERE project_id='q' AND id='run'",
                        [],
                    )
                    .expect("commit removal of only the prompt name"),
                1
            );
        }
        assert_eq!(sweep(observed_at).await, page(0));
        assert_eq!(rows(&reader)[0].5, Some(observed_at));
        assert_eq!(sweep(observed_at + GRACE_MS - 1).await, page(0));
        assert_eq!(disk.get(&hash).expect("bytes remain during grace"), bytes);
        assert_eq!(sweep(observed_at + GRACE_MS).await, page(1));
        assert!(rows(&reader).is_empty());
        storage.close().await.expect("close invented storage");
    }
}

#[cfg(test)]
mod builtin25_stream_tests {
    use super::*;
    use crate::data_dir::confined::ConfinedDir;
    use std::os::unix::fs::symlink;

    #[test]
    fn retained_comparison_boundaries_mismatch_and_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(temp.path()).unwrap();
        let disk = DiskBlobStore::open(&root).unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE task_attachments(project_id,task_id,name,sha256); CREATE TABLE blobs(project_id,sha256,size,storage_location);").unwrap();
        let refs = BlobReferences::new(&disk, "p");
        assert!(!refs.matches_attachment(&conn, "t", "a", b"").unwrap());
        for length in [0, 1, 65_535, 65_536, 65_537, 67_108_864] {
            let mut bytes = vec![42; length];
            let hash = disk.put(&bytes).unwrap();
            conn.execute("DELETE FROM task_attachments", []).unwrap();
            conn.execute("DELETE FROM blobs", []).unwrap();
            conn.execute(
                "INSERT INTO task_attachments VALUES('p','t','a',?1)",
                [hash.to_string()],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO blobs VALUES('p',?1,?2,'disk')",
                params![hash.to_string(), length as i64],
            )
            .unwrap();
            assert!(refs.matches_attachment(&conn, "t", "a", &bytes).unwrap());
            if length > 0 {
                bytes[length - 1] ^= 1;
                assert!(!refs.matches_attachment(&conn, "t", "a", &bytes).unwrap());
                bytes[length - 1] ^= 1;
            }
            assert_eq!(
                refs.load_attachment(&conn, "t", "a").unwrap().as_deref(),
                Some(bytes.as_slice())
            );
            assert!(
                !refs
                    .matches_attachment(&conn, "t", "a", b"different")
                    .unwrap()
            );
            conn.execute("UPDATE blobs SET size=size+1", []).unwrap();
            assert!(matches!(
                refs.matches_attachment(&conn, "t", "a", &bytes),
                Err(ReferenceError::Metadata)
            ));
            conn.execute("UPDATE blobs SET size=size-1", []).unwrap();
        }
    }

    #[test]
    fn saved_truncation_corruption_extra_byte_and_symlink_are_refused() {
        let temp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(temp.path()).unwrap();
        let disk = DiskBlobStore::open(&root).unwrap();
        let bytes = vec![3; 65_537];
        let hash = disk.put(&bytes).unwrap();
        let text = hash.to_string();
        let path = temp
            .path()
            .join("blobs/sha256")
            .join(&text[..2])
            .join(&text[2..4])
            .join(&text);
        for bad in [&bytes[..65_536], b"changed"] {
            std::fs::write(&path, bad).unwrap();
            assert!(matches!(
                disk.matches(&hash, &bytes),
                Err(BlobError::Corrupt(_))
            ));
        }
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(super::super::MAX_BLOB_BYTES + 1).unwrap();
        assert!(matches!(
            disk.matches(&hash, &bytes),
            Err(BlobError::TooLarge { .. })
        ));
        std::fs::remove_file(&path).unwrap();
        let outside = temp.path().join("outside");
        std::fs::write(&outside, b"untouched").unwrap();
        symlink(&outside, &path).unwrap();
        assert!(matches!(
            disk.matches(&hash, &bytes),
            Err(BlobError::Confined(_))
        ));
        assert_eq!(std::fs::read(outside).unwrap(), b"untouched");
    }
}
