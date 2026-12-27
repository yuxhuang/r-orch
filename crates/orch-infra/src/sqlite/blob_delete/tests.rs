//! Issue 135 on the real writer, intent rows, registration upsert and disk store. These tests
//! seed authority for the inactive performer. The T15 sweep and its eligibility policy are separate.
use super::*;
use crate::blob::{BlobReferences, DiskBlobStore};
use crate::data_dir::DataDir;
use crate::sqlite::{
    ConnectionRole, Synchronous, Writer, migrations::migrate, open_connection, test_data,
};
use orch_core::store::Principal;
use orch_core::store::intents::DONE_RETENTION_MS;
use rusqlite::params;
use std::sync::{Mutex, TryLockError, mpsc};
use std::time::Duration;

const OLD: &str = "old-project";
const NEW: &str = "new-project";
const GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
const NOW: i64 = 10 * GRACE_MS;
const PATIENCE: Duration = Duration::from_secs(20);

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

struct Fixture {
    disk: Arc<DiskBlobStore>,
    data: DataDir,
    _temp: tempfile::TempDir,
    bytes: Vec<u8>,
    hash: BlobHash,
}

impl Fixture {
    fn new() -> Self {
        let (temp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        drop(conn);
        let disk = Arc::new(DiskBlobStore::open(data.root()).unwrap());
        // Binary and over the inline threshold; every comparison is of all of it.
        let bytes: Vec<u8> = (0..131_073).map(|i| (i % 251) as u8).collect();
        let hash = BlobHash::of(&bytes);
        Self {
            disk,
            data,
            _temp: temp,
            bytes,
            hash,
        }
    }

    /// The handle is owned by `work`, so a failed assertion drops it and the writer ends.
    fn with_writer<T>(&self, work: impl FnOnce(WriterHandle) -> T) -> T {
        let (writer, handle) = Writer::open(&self.data, Synchronous::Normal, 8).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| writer.run());
            work(handle)
        })
    }

    /// As production publishes: bytes first, then the row, inside one writer unit.
    fn register(
        &self,
        writer: &WriterHandle,
        project: &'static str,
        commit: bool,
    ) -> WriteReceipt<()> {
        let (disk, bytes) = (self.disk.clone(), self.bytes.clone());
        writer
            .submit(Lane::Entities, None, move |tx| {
                let hash = disk.put(&bytes).map_err(SqliteError::EntityPublication)?;
                BlobReferences::register_published(tx, project, &hash, bytes.len() as i64, NOW)
                    .map_err(|e| SqliteError::Unrepresentable(e.to_string()))?;
                tx.execute(
                    "INSERT INTO task_attachments(project_id,task_id,name,sha256) VALUES(?1,'task','payload',?2)",
                    params![project, hash.to_string()],
                )?;
                if commit {
                    Ok(())
                } else {
                    Err(SqliteError::TransactionAborted)
                }
            })
            .unwrap()
    }

    fn enqueue(&self, writer: &WriterHandle, payload: IntentPayload) -> u64 {
        writer
            .submit(Lane::Maintenance, None, move |tx| {
                Ok(Intents::new(tx, &caller(OLD)).add_intent(&payload, NOW)?.id)
            })
            .unwrap()
            .wait()
            .unwrap()
    }

    fn delete_intent(&self) -> IntentPayload {
        IntentPayload::BlobDelete {
            hash: self.hash.to_string(),
        }
    }

    /// Every name and row of one project's registration goes.
    fn unregister(&self, writer: &WriterHandle, project: &'static str) {
        let hash = self.hash.to_string();
        writer
            .submit(Lane::Maintenance, None, move |tx| {
                tx.execute(
                    "DELETE FROM task_attachments WHERE project_id=?1 AND sha256=?2",
                    params![project, hash],
                )?;
                tx.execute(
                    "DELETE FROM blobs WHERE project_id=?1 AND sha256=?2",
                    params![project, hash],
                )?;
                Ok(())
            })
            .unwrap()
            .wait()
            .unwrap();
    }

    fn mark_unreferenced(&self, writer: &WriterHandle, since: i64) {
        let hash = self.hash.to_string();
        writer
            .submit(Lane::Maintenance, None, move |tx| {
                assert_eq!(
                    tx.execute(
                        "DELETE FROM task_attachments WHERE project_id=?1 AND sha256=?2",
                        params![OLD, hash],
                    )?,
                    1
                );
                assert_eq!(
                    tx.execute(
                        "UPDATE blobs SET unreferenced_since=?3 WHERE project_id=?1 AND sha256=?2",
                        params![OLD, hash, since],
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap()
            .wait()
            .unwrap();
    }

    /// Exact cutoff for this one-project fixture. The product sweep must also validate all
    /// names and projects and make the removal durable before it releases the intent.
    fn retire_marked(&self, writer: &WriterHandle, now: i64, commit: bool) -> Result<Option<u64>> {
        let hash = self.hash.to_string();
        let payload = self.delete_intent();
        writer
            .submit(Lane::Maintenance, None, move |tx| {
                let removed = tx.execute(
                    "DELETE FROM blobs WHERE project_id=?1 AND sha256=?2 AND unreferenced_since<=?3",
                    params![OLD, hash, now - GRACE_MS],
                )?;
                if removed == 0 {
                    return Ok(None);
                }
                let id = Intents::new(tx, &caller(OLD)).add_intent(&payload, now)?.id;
                if commit {
                    Ok(Some(id))
                } else {
                    Err(SqliteError::TransactionAborted)
                }
            })?
            .wait()
    }

    fn pending_delete(&self, writer: &WriterHandle) -> u64 {
        self.register(writer, OLD, true).wait().unwrap();
        self.mark_unreferenced(writer, NOW - GRACE_MS);
        self.retire_marked(writer, NOW, true).unwrap().unwrap()
    }

    fn intent_count(&self) -> i64 {
        let conn =
            open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.query_row(
            "SELECT count(*) FROM intents WHERE project_id=?1",
            [OLD],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn submit_delete<S>(
        &self,
        writer: &WriterHandle,
        blobs: Arc<S>,
        exclusion: &DeletionExclusion,
        project: &str,
        intent: u64,
    ) -> WriteReceipt<BlobDeleteOutcome>
    where
        S: BlobStore<Hash = BlobHash, Error = BlobError> + 'static,
    {
        submit_blob_delete(
            writer,
            blobs,
            exclusion.clone(),
            caller(project),
            intent,
            NOW + 1,
        )
        .unwrap()
    }

    fn delete(&self, writer: &WriterHandle, intent: u64) -> BlobDeleteOutcome {
        self.submit_delete(
            writer,
            self.disk.clone(),
            &DeletionExclusion::default(),
            OLD,
            intent,
        )
        .wait()
        .unwrap()
    }

    fn done_at(&self, intent: u64) -> Option<i64> {
        let conn =
            open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.query_row(
            "SELECT done_at FROM intents WHERE project_id=?1 AND id=?2",
            params![OLD, intent as i64],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn registrations(&self) -> Vec<(String, Option<i64>)> {
        let conn =
            open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.prepare(
            "SELECT project_id,unreferenced_since FROM blobs WHERE sha256=?1 ORDER BY project_id",
        )
        .unwrap()
        .query_map([self.hash.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    fn assert_file_whole(&self) {
        assert_eq!(self.disk.get(&self.hash).unwrap(), self.bytes);
    }

    fn assert_file_gone(&self) {
        assert!(matches!(
            self.disk.get(&self.hash),
            Err(BlobError::NotFound(_))
        ));
    }

    /// Through the project's live reference, not only by hash.
    fn assert_readable(&self, project: &str) {
        let conn =
            open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        assert_eq!(
            BlobReferences::new(&self.disk, project)
                .load_attachment(&conn, "task", "payload")
                .unwrap(),
            Some(self.bytes.clone())
        );
    }
}

type Remove =
    dyn Fn(&DiskBlobStore, &BlobHash) -> std::result::Result<bool, BlobError> + Send + Sync;

/// The real disk store with one step around its unlink.
struct Hooked {
    disk: Arc<DiskBlobStore>,
    remove: Box<Remove>,
}

impl BlobStore for Hooked {
    type Hash = BlobHash;
    type Error = BlobError;
    fn put(&self, bytes: &[u8]) -> std::result::Result<BlobHash, BlobError> {
        self.disk.put(bytes)
    }
    fn get(&self, hash: &BlobHash) -> std::result::Result<Vec<u8>, BlobError> {
        self.disk.get(hash)
    }
    fn remove(&self, hash: &BlobHash) -> std::result::Result<bool, BlobError> {
        (self.remove)(&self.disk, hash)
    }
}

#[test]
fn an_unregistered_hash_is_unlinked_and_its_intent_finished() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        f.assert_file_whole();
        assert_eq!(f.done_at(intent), None);
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::Deleted);
        f.assert_file_gone();
        assert_eq!(f.done_at(intent), Some(NOW + 1));
    });
}

#[test]
fn fixture_cutoff_and_aborted_enqueue_survive_writer_reopen() {
    let f = Fixture::new();
    let since = NOW - GRACE_MS;
    f.with_writer(|writer| {
        f.register(&writer, OLD, true).wait().unwrap();
        f.mark_unreferenced(&writer, since);

        assert_eq!(f.retire_marked(&writer, NOW - 1, true).unwrap(), None);
        assert_eq!(f.registrations(), vec![(OLD.into(), Some(since))]);
        assert_eq!(f.intent_count(), 0);
        f.assert_file_whole();

        assert!(matches!(
            f.retire_marked(&writer, NOW, false),
            Err(SqliteError::TransactionAborted)
        ));
    });
    let intent = f.with_writer(|writer| {
        assert_eq!(f.registrations(), vec![(OLD.into(), Some(since))]);
        assert_eq!(f.intent_count(), 0);
        f.assert_file_whole();
        f.retire_marked(&writer, NOW + 1, true).unwrap().unwrap()
    });
    f.with_writer(|writer| {
        assert!(f.registrations().is_empty());
        assert_eq!(f.intent_count(), 1);
        assert_eq!(f.done_at(intent), None);
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::Deleted);
        f.assert_file_gone();
    });
}

#[test]
fn a_pinned_snapshot_reads_the_original_attachment_after_registration_retirement() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        f.register(&writer, OLD, true).wait().unwrap();
        let exclusion = DeletionExclusion::default();
        let pin = exclusion.hold();
        let mut conn =
            open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let snapshot = conn.transaction().unwrap();
        let references = BlobReferences::new(&f.disk, OLD);
        assert_eq!(
            references
                .load_attachment(&snapshot, "task", "payload")
                .unwrap(),
            Some(f.bytes.clone())
        );

        f.mark_unreferenced(&writer, NOW - GRACE_MS);
        let intent = f.retire_marked(&writer, NOW, true).unwrap().unwrap();
        assert!(f.registrations().is_empty());
        let perform = || {
            f.submit_delete(&writer, f.disk.clone(), &exclusion, OLD, intent)
                .wait()
                .unwrap()
        };
        assert_eq!(perform(), BlobDeleteOutcome::Deferred);
        assert_eq!(f.done_at(intent), None);
        let hydrated = references
            .load_attachment(&snapshot, "task", "payload")
            .unwrap()
            .unwrap();
        drop(snapshot);
        // A backup can still be copying an object after its SQL snapshot closes.
        assert_eq!(perform(), BlobDeleteOutcome::Deferred);
        assert_eq!(hydrated, f.bytes);
        f.assert_file_whole();
        drop(pin);
        assert_eq!(perform(), BlobDeleteOutcome::Deleted);
        f.assert_file_gone();
    });
}

#[test]
fn a_fresh_rolled_back_publication_reopens_without_an_intent() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        assert!(matches!(
            f.register(&writer, OLD, false).wait(),
            Err(SqliteError::TransactionAborted)
        ));
    });
    f.with_writer(|writer| {
        assert!(f.registrations().is_empty());
        assert_eq!(f.intent_count(), 0);
        f.assert_file_whole();
        f.register(&writer, NEW, true).wait().unwrap();
        f.assert_readable(NEW);
    });
}

#[test]
fn another_project_registering_after_enqueue_keeps_the_bytes() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        f.register(&writer, NEW, true).wait().unwrap();
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::Retained);
        f.assert_readable(NEW);
        assert_eq!(f.registrations(), vec![(NEW.into(), None)]);
        assert_eq!(f.done_at(intent), Some(NOW + 1));
    });
}

// The performer takes no deletion authority from a mark or an age: only the sweep, after its
// seven days, removes a row. Inside grace, past it and unmarked all retain, and stay as they are.
#[test]
fn any_registration_retains_whatever_its_mark_or_age() {
    for mark in [None, Some(NOW - 1), Some(NOW - GRACE_MS - 1)] {
        let f = Fixture::new();
        f.with_writer(|writer| {
            let intent = f.pending_delete(&writer);
            f.register(&writer, NEW, true).wait().unwrap();
            let conn =
                open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            conn.execute("DELETE FROM task_attachments", []).unwrap();
            conn.execute("UPDATE blobs SET unreferenced_since=?1", [mark])
                .unwrap();
            drop(conn);
            assert_eq!(
                f.delete(&writer, intent),
                BlobDeleteOutcome::Retained,
                "{mark:?}"
            );
            f.assert_file_whole();
            assert_eq!(f.registrations(), vec![(NEW.into(), mark)]);
        });
    }
}

#[test]
fn a_finished_intent_never_regains_authority_on_replay() {
    // Finished by retention of the file: still obsolete after that registration goes too.
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        f.register(&writer, NEW, true).wait().unwrap();
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::Retained);
        f.unregister(&writer, NEW);
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::AlreadyDone);
        f.assert_file_whole();
    });
    // Finished by deletion: a replay leaves bytes published since, registered or not.
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::Deleted);
        f.disk.put(&f.bytes).unwrap();
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::AlreadyDone);
        f.assert_file_whole();
        // And after intent retention has deleted the finished row.
        let removed = writer
            .submit(Lane::Maintenance, None, |tx| {
                Intents::new(tx, &caller(OLD))
                    .delete_finished_intents(NOW + 1 + DONE_RETENTION_MS, 1)
            })
            .unwrap()
            .wait()
            .unwrap();
        assert_eq!(removed, 1);
        assert_eq!(f.intent_count(), 0);
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::AlreadyDone);
        f.assert_file_whole();
    });
}

#[test]
fn a_second_intent_for_one_hash_is_harmless() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let first = f.pending_delete(&writer);
        let second = f.enqueue(&writer, f.delete_intent());
        let third = f.enqueue(&writer, f.delete_intent());
        assert_eq!(f.delete(&writer, first), BlobDeleteOutcome::Deleted);
        assert_eq!(f.delete(&writer, second), BlobDeleteOutcome::Absent);
        assert_eq!(f.done_at(second), Some(NOW + 1));
        f.register(&writer, NEW, true).wait().unwrap();
        assert_eq!(f.delete(&writer, third), BlobDeleteOutcome::Retained);
        f.assert_readable(NEW);
    });
}

#[test]
fn a_rolled_back_registration_leaves_an_orphan_that_is_collected_and_republished() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        assert!(matches!(
            f.register(&writer, NEW, false).wait(),
            Err(SqliteError::TransactionAborted)
        ));
        assert_eq!(f.registrations(), vec![]);
        f.assert_file_whole();
        assert_eq!(f.delete(&writer, intent), BlobDeleteOutcome::Deleted);
        f.assert_file_gone();
        f.register(&writer, NEW, true).wait().unwrap();
        f.assert_readable(NEW);
    });
}

#[test]
fn a_removal_that_fails_or_is_interrupted_leaves_the_intent_pending() {
    for unlinked_first in [false, true] {
        let f = Fixture::new();
        f.with_writer(|writer| {
            let intent = f.pending_delete(&writer);
            // With the unlink done, the error stands for a stop before the commit.
            let broken = Arc::new(Hooked {
                disk: f.disk.clone(),
                remove: Box::new(move |disk, hash| {
                    if unlinked_first {
                        disk.remove(hash)?;
                    }
                    Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into())
                }),
            });
            let failed = f
                .submit_delete(&writer, broken, &DeletionExclusion::default(), OLD, intent)
                .wait();
            assert!(matches!(failed, Err(SqliteError::EntityPublication(_))));
            assert_eq!(f.done_at(intent), None);
            // The writer is not latched by it, and the replay finishes.
            let expected = if unlinked_first {
                BlobDeleteOutcome::Absent
            } else {
                BlobDeleteOutcome::Deleted
            };
            assert_eq!(f.delete(&writer, intent), expected);
            f.assert_file_gone();
        });
    }
}

#[test]
fn a_backup_hold_defers_until_every_holder_releases() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        let exclusion = DeletionExclusion::default();
        let first = exclusion.hold();
        let second = exclusion.clone().hold();
        let attempt = || {
            f.submit_delete(&writer, f.disk.clone(), &exclusion, OLD, intent)
                .wait()
                .unwrap()
        };
        assert_eq!(attempt(), BlobDeleteOutcome::Deferred);
        drop(first);
        assert_eq!(attempt(), BlobDeleteOutcome::Deferred);
        f.assert_file_whole();
        assert_eq!(f.done_at(intent), None);
        drop(second);
        assert_eq!(attempt(), BlobDeleteOutcome::Deleted);
        f.assert_file_gone();
    });
}

#[test]
fn a_deferred_attachment_publisher_holds_the_deduplicated_bytes_until_commit() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        let exclusion = DeletionExclusion::default();
        let hold = exclusion.hold();
        let conn =
            open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        conn.execute(
            "INSERT INTO tasks (project_id,id,title,description,status,priority,attempts,max_attempts,
                                position,created_by_kind,created_at,updated_at,revision)
             VALUES (?1,'task','t','','todo',1,0,3,0,'owner',0,0,1)",
            [NEW],
        )
        .unwrap();
        let mut deferred =
            Transaction::new_unchecked(&conn, rusqlite::TransactionBehavior::Deferred).unwrap();

        // This staged put uses the existing file before the transaction has written a row.
        f.assert_file_whole();
        assert_eq!(f.disk.put(&f.bytes).unwrap(), f.hash);
        let perform = || {
            f.submit_delete(&writer, f.disk.clone(), &exclusion, OLD, intent)
                .wait()
                .unwrap()
        };
        assert_eq!(perform(), BlobDeleteOutcome::Deferred);
        assert!(f.registrations().is_empty());
        assert_eq!(f.done_at(intent), None);
        f.assert_file_whole();

        let hash = BlobReferences::new(&f.disk, NEW)
            .store_attachment(&mut deferred, "task", "payload", &f.bytes, NOW)
            .unwrap();
        assert_eq!(hash, f.hash);
        deferred.commit().unwrap();
        drop(hold);

        assert_eq!(perform(), BlobDeleteOutcome::Retained);
        f.assert_readable(NEW);
    });
}

#[test]
fn neither_a_registration_nor_a_hold_enters_between_the_recheck_and_the_unlink() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        let (entered, at_unlink) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let released = Mutex::new(released);
        let paused = Arc::new(Hooked {
            disk: f.disk.clone(),
            remove: Box::new(move |disk, hash| {
                entered.send(()).unwrap();
                // A failed assertion drops the sender, so this cannot hang the test.
                let _ = released.lock().unwrap().recv_timeout(PATIENCE);
                disk.remove(hash)
            }),
        });
        let exclusion = DeletionExclusion::default();
        let deletion = f.submit_delete(&writer, paused, &exclusion, OLD, intent);
        at_unlink.recv_timeout(PATIENCE).unwrap();

        // Any other writing connection is shut out, so no publisher can reach its put.
        let other = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        other.busy_timeout(Duration::ZERO).unwrap();
        let refused = other.execute_batch("BEGIN IMMEDIATE").unwrap_err();
        assert_eq!(
            refused.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy)
        );
        drop(other);
        let registration = f.register(&writer, NEW, true);
        // The holder uses this same mutex. Probe it from this thread while remove is paused,
        // so a thread that has yet to be scheduled cannot make this assertion pass.
        assert!(matches!(
            exclusion.0.try_lock(),
            Err(TryLockError::WouldBlock)
        ));
        f.assert_file_whole();

        release.send(()).unwrap();
        assert_eq!(deletion.wait().unwrap(), BlobDeleteOutcome::Deleted);
        drop(exclusion.hold());
        registration.wait().unwrap();
        // The registration ran after the unlink, so it wrote the bytes again.
        f.assert_readable(NEW);
        assert_eq!(f.registrations(), vec![(NEW.into(), None)]);
    });
}

#[test]
fn only_this_projects_blob_delete_intents_are_performed() {
    let f = Fixture::new();
    f.with_writer(|writer| {
        let intent = f.pending_delete(&writer);
        let other_kind = f.enqueue(&writer, IntentPayload::WorkspaceRemove { task: "t".into() });
        for (project, id) in [(OLD, other_kind), (OLD, other_kind + 1), (NEW, intent)] {
            let refused = f
                .submit_delete(
                    &writer,
                    f.disk.clone(),
                    &DeletionExclusion::default(),
                    project,
                    id,
                )
                .wait();
            assert!(
                matches!(
                    refused,
                    Err(SqliteError::Store(StoreError::InvalidIntent(_)))
                ),
                "{project} {id}: {refused:?}"
            );
        }
        assert_eq!(f.done_at(intent), None);
        assert_eq!(f.done_at(other_kind), None);
        f.assert_file_whole();
    });
}

mod sweep;
