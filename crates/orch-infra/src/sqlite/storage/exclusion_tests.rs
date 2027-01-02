//! Issue 135: the one blob exclusion of a data directory, on the real storage. Every project, task
//! and object here is invented. Holders take independent handles, so the directory's own lock
//! must join them with the storage-owned performer.
use super::*;
use crate::blob::{BlobError, BlobHash, BlobReferences, DiskBlobStore};
use crate::sqlite::{
    BlobDeleteOutcome, ConnectionRole, DeletionExclusion, Lane, SqliteError, Synchronous,
    WriteOutcome,
    backup::{PROBE, Phase},
    blob_delete::submit_blob_delete_for_test,
    connection::verify::IntegrityMode,
    intents::Intents,
    open_connection, submit_blob_delete, test_support, verify,
};
use orch_core::store::{Principal, StorageExt, intents::IntentPayload};
use rusqlite::{Transaction, params};
use std::{fs, path::PathBuf, sync::mpsc, thread};
use tokio_util::sync::CancellationToken;

const PATIENCE: Duration = Duration::from_secs(30);
/// How long a call that has to stay shut out is given to get in.
const SHUT_OUT: Duration = Duration::from_millis(200);
const NOW: i64 = 1_000_000;
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

/// Where an armed pause reports the arrival and waits to be ended.
type Armed = (mpsc::Sender<()>, mpsc::Receiver<()>);

/// A pause taken once, by whoever reaches it after it is armed.
#[derive(Clone, Default)]
struct Pause(Arc<Mutex<Option<Armed>>>);

impl Pause {
    /// The receiver reports the arrival; the sender, used or dropped, ends the pause.
    fn arm(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, at_pause) = mpsc::channel();
        let (release, released) = mpsc::channel();
        *self.0.lock().expect("pause lock") = Some((entered, released));
        (at_pause, release)
    }

    fn pass(&self) {
        let armed = self.0.lock().expect("pause lock").take();
        if let Some((entered, released)) = armed {
            let _ = entered.send(());
            let _ = released.recv_timeout(PATIENCE);
        }
    }
}

/// Waits without blocking the runtime, which the paused call may need.
async fn reached(at_pause: &mpsc::Receiver<()>) {
    let deadline = Instant::now() + PATIENCE;
    while at_pause.try_recv().is_err() {
        assert!(
            Instant::now() < deadline,
            "the call never reached the pause"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

struct Fixture {
    storage: SqliteStorage,
    commit: test_support::CommitControl,
    data: Arc<DataDir>,
    temp: tempfile::TempDir,
}

impl Fixture {
    fn new(options: StorageOptions) -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("invented database");
        crate::sqlite::migrations::migrate(&data, &mut conn).expect("current schema");
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .expect("invented project");
        drop(conn);
        let data = Arc::new(data);
        let (storage, commit) =
            test_support::open(data.clone(), options).expect("invented storage");
        Self {
            storage,
            commit,
            data,
            temp,
        }
    }

    /// A stop of the storage and a new one over the same directory.
    async fn restart(&mut self) {
        self.storage.close().await.expect("close invented storage");
        self.storage = SqliteStorage::open(self.data.clone(), StorageOptions::default())
            .expect("open the storage again");
    }

    fn write<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> crate::sqlite::Result<T> + Send + 'static,
    ) -> T {
        self.storage
            .owner
            .writer
            .submit(Lane::Maintenance, None, work)
            .expect("writer admits the step")
            .wait()
            .expect("the step commits")
    }

    fn disk(&self) -> DiskBlobStore {
        DiskBlobStore::open(self.data.root()).expect("disk store")
    }

    fn object(&self, hash: &BlobHash) -> PathBuf {
        let name = hash.to_string();
        self.data
            .database_path()
            .with_file_name("blobs")
            .join("sha256")
            .join(&name[..2])
            .join(&name[2..4])
            .join(name)
    }

    fn intent(&self, hash: BlobHash) -> u64 {
        self.write(move |tx| {
            let payload = IntentPayload::BlobDelete {
                hash: hash.to_string(),
            };
            Ok(Intents::new(tx, &caller()).add_intent(&payload, NOW)?.id)
        })
    }

    fn done(&self, intent: u64) -> bool {
        self.write(move |tx| {
            Ok(tx.query_row(
                "SELECT done_at IS NOT NULL FROM intents WHERE project_id='p' AND id=?1",
                [intent as i64],
                |row| row.get(0),
            )?)
        })
    }

    fn submit_delete(
        &self,
        blobs: Arc<DiskBlobStore>,
        intent: u64,
    ) -> crate::sqlite::WriteReceipt<BlobDeleteOutcome> {
        let exclusion = DeletionExclusion::default();
        submit_blob_delete_for_test(
            &self.storage.owner.writer,
            blobs,
            exclusion,
            caller(),
            intent,
            NOW,
        )
        .expect("writer admits the performer")
    }

    fn perform(&self, intent: u64) -> BlobDeleteOutcome {
        self.submit_delete(Arc::new(self.disk()), intent)
            .wait()
            .expect("the performer settles")
    }

    /// The first answer that is no deferral. A reader's worker ends its hold in its own time.
    async fn settled(&self, intent: u64) -> BlobDeleteOutcome {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let outcome = self.perform(intent);
            if outcome != BlobDeleteOutcome::Deferred {
                return outcome;
            }
            assert!(Instant::now() < deadline, "a hold was never released");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn publish(&self, bytes: &[u8]) -> PublishedAttachments {
        self.storage
            .publish_attachments(
                caller(),
                vec![("a.png".into(), bytes.to_vec())],
                &DeletionExclusion::default(),
            )
            .expect("publish the invented bytes")
    }

    async fn attach(&self, task: &'static str, files: PublishedAttachments) -> WriteOutcome {
        let mut write = self
            .storage
            .retained_write(caller(), store::Lane::Entities, None);
        write
            .attempt_attached(files, attaching(task))
            .await
            .expect("writer receipt")
            .outcome
    }

    async fn attached(&self, task: &'static str, bytes: &[u8]) -> BlobHash {
        let files = self.publish(bytes);
        assert_eq!(self.attach(task, files).await, WriteOutcome::Committed);
        BlobHash::of(bytes)
    }

    /// Every row that registers or names the object goes, and its intent is added.
    fn retire(&self, hash: BlobHash) -> u64 {
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM task_attachments WHERE project_id='p' AND sha256=?1",
                [hash.to_string()],
            )?;
            tx.execute(
                "DELETE FROM blobs WHERE project_id='p' AND sha256=?1",
                [hash.to_string()],
            )?;
            Ok(())
        });
        self.intent(hash)
    }

    async fn read(&self, task: &str) -> AttachmentRead {
        self.storage
            .read_attachment(caller(), task, "a.png")
            .await
            .expect("attachment read")
            .0
    }
}

#[tokio::test]
async fn staged_run_prompt_protects_due_parts_until_writer_registration() {
    let fixture = Fixture::new(StorageOptions::default());
    let exclusion = DeletionExclusion::default();
    let disk = fixture.disk();
    for (index, prompt) in [
        String::new(),
        "π".repeat(65_537),
        "x".repeat(crate::blob::MAX_BLOB_BYTES as usize - 1) + "é",
    ]
    .into_iter()
    .enumerate()
    {
        let parts: Vec<_> = if prompt.is_empty() {
            vec![b"".as_slice()]
        } else {
            prompt
                .as_bytes()
                .chunks(crate::blob::MAX_BLOB_BYTES as usize)
                .collect()
        };
        let due = disk.put(parts[0]).expect("equal bytes already on disk");
        let intent = fixture.intent(due);
        let staged = fixture
            .storage
            .stage_run_prompt(&prompt, &exclusion)
            .expect("publish actual prompt objects");
        assert!(staged.matches(&prompt));
        assert_eq!(fixture.perform(intent), BlobDeleteOutcome::Deferred);
        assert!(!fixture.done(intent));
        for bytes in &parts {
            let hash = BlobHash::of(bytes);
            assert_eq!(disk.get(&hash).expect("part exists before TX2"), *bytes);
        }

        let id = format!("run_prompt{index}");
        let mut run = orch_core::test_support::make_run();
        run.id = id.clone();
        run.prompt = prompt.clone();
        fixture
            .storage
            .transaction(caller(), store::Lane::Claims, move |unit| {
                let _custody = staged;
                unit.create(Entity::Run(Box::new(run)))?;
                Ok(())
            })
            .await
            .expect("writer registers the native Run");
        assert_eq!(fixture.perform(intent), BlobDeleteOutcome::Retained);

        let digest = BlobHash::of(prompt.as_bytes()).to_string();
        let expected: Vec<_> = parts
            .into_iter()
            .map(|bytes| (BlobHash::of(bytes).to_string(), bytes.len() as i64))
            .collect();
        let selected_id = id.clone();
        fixture.write(move |tx| {
            let (hash,): (String,) = tx.query_row(
                "SELECT prompt_sha256 FROM runs WHERE project_id='p' AND id=?1",
                [&selected_id],
                |row| Ok((row.get(0)?,)),
            )?;
            let mut refs = tx.prepare(
                "SELECT sha256,size FROM entity_blob_refs WHERE project_id='p' AND family='run' AND entity_key=?1 AND locator='/prompt' ORDER BY ordinal",
            )?;
            let refs = refs
                .query_map([selected_id], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(hash, digest);
            assert_eq!(refs, expected);
            Ok(())
        });
        let view = fixture
            .storage
            .read(caller())
            .await
            .expect("native snapshot");
        let record = view
            .get(EntityKind::Run, &id)
            .await
            .expect("native read")
            .expect("Run row");
        let Entity::Run(run) = record.entity else {
            panic!("Run row")
        };
        assert_eq!(run.prompt, prompt);
    }
    fixture
        .storage
        .close()
        .await
        .expect("close invented storage");
}

#[tokio::test]
async fn abandoned_staged_prompt_releases_deletion_custody_without_registering() {
    let fixture = Fixture::new(StorageOptions::default());
    let prompt = "an abandoned start";
    let hash = fixture
        .disk()
        .put(prompt.as_bytes())
        .expect("equal due bytes");
    let intent = fixture.intent(hash);
    let staged = fixture
        .storage
        .stage_run_prompt(prompt, &DeletionExclusion::default())
        .expect("stage prompt");
    assert_eq!(fixture.perform(intent), BlobDeleteOutcome::Deferred);
    drop(staged);
    assert_eq!(fixture.perform(intent), BlobDeleteOutcome::Deleted);
    assert!(fixture.done(intent));
    assert!(!fixture.object(&hash).exists());
    fixture
        .storage
        .close()
        .await
        .expect("close invented storage");
}

fn attaching(task: &'static str) -> AttachedWork {
    Box::new(move |unit| {
        let entity = Entity::Task(Box::new(
            serde_json::from_value(serde_json::json!({
                "id": task, "title": "Invented", "description": "", "status": "todo",
                "priority": 2, "labels": [], "created_at": "2026-01-01T00:00:00.000Z",
                "updated_at": "2026-01-01T00:00:00.000Z", "attempts": 0,
                "max_attempts": 3, "attachments": ["a.png"]
            }))
            .expect("invented task encodes"),
        ));
        unit.create(entity)?;
        Ok(Some(task.into()))
    })
}

#[tokio::test]
async fn f15_publish_delete_order_and_settlement() {
    let commit = Pause::default();
    let at_commit = commit.clone();
    let f = Fixture::new(StorageOptions {
        write_completion_probe: Some(Arc::new(move |_: &Transaction<'_>| at_commit.pass())),
        ..StorageOptions::default()
    });

    // The bytes are written and no row names them. The intent has to wait.
    let first = b"invented first object";
    let hash = BlobHash::of(first);
    let files = f.publish(first);
    let intent = f.intent(hash);
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    assert!(!f.done(intent));
    assert_eq!(fs::read(f.object(&hash)).expect("object stays"), first);

    // The waiter goes away with the unit still open. The performer queues behind it.
    let (at_pause, release) = commit.arm();
    let mut write = f
        .storage
        .retained_write(caller(), store::Lane::Entities, None);
    let abandoned = tokio::time::timeout(
        Duration::from_millis(1),
        write.attempt_attached(files, attaching("tsk_first")),
    )
    .await;
    assert!(abandoned.is_err(), "the unit is paused before its commit");
    reached(&at_pause).await;
    let queued = f.submit_delete(Arc::new(f.disk()), intent);
    release.send(()).expect("resume the unit");
    assert_eq!(
        queued.wait().expect("the performer settles"),
        BlobDeleteOutcome::Retained
    );
    assert_eq!(
        f.read("tsk_first").await,
        AttachmentRead::Found(first.to_vec())
    );

    // The other order: the unlink is under way when a publisher of the same bytes arrives.
    let second = b"invented second object";
    let hash = f.disk().put(second).expect("an earlier unregistered put");
    let intent = f.intent(hash);
    let unlink = Pause::default();
    let (at_unlink, release) = unlink.arm();
    let paused = Arc::new(
        DiskBlobStore::with_remove_hooks(
            f.data.root(),
            move || {
                unlink.pass();
                Ok(())
            },
            false,
        )
        .expect("disk store with a paused unlink"),
    );
    let deletion = f.submit_delete(paused, intent);
    reached(&at_unlink).await;
    let files = thread::scope(|scope| {
        let (published, arrival) = mpsc::channel();
        let publisher = &f;
        scope.spawn(move || {
            published
                .send(publisher.publish(second))
                .expect("the test waits for the publisher");
        });
        assert!(
            arrival.recv_timeout(SHUT_OUT).is_err(),
            "a publisher entered during the unlink"
        );
        release.send(()).expect("resume the unlink");
        arrival
            .recv_timeout(PATIENCE)
            .expect("the publisher resumes")
    });
    assert_eq!(
        deletion.wait().expect("the performer settles"),
        BlobDeleteOutcome::Deleted
    );
    assert_eq!(fs::read(f.object(&hash)).expect("written again"), second);
    assert_eq!(f.attach("tsk_second", files).await, WriteOutcome::Committed);
    assert_eq!(
        f.read("tsk_second").await,
        AttachmentRead::Found(second.to_vec())
    );

    // A rollback with its waiter gone: the queued performer collects the bytes.
    let third = b"invented third object";
    let hash = BlobHash::of(third);
    let files = f.publish(third);
    let intent = f.intent(hash);
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    let (at_pause, release) = commit.arm();
    let mut write = f
        .storage
        .retained_write(caller(), store::Lane::Entities, None);
    let abandoned = tokio::time::timeout(
        Duration::from_millis(1),
        // The task exists already, so the unit cannot commit.
        write.attempt_attached(files, attaching("tsk_first")),
    )
    .await;
    assert!(abandoned.is_err(), "the unit is paused before its rollback");
    reached(&at_pause).await;
    let queued = f.submit_delete(Arc::new(f.disk()), intent);
    release.send(()).expect("resume the unit");
    assert_eq!(
        queued.wait().expect("the performer settles"),
        BlobDeleteOutcome::Deleted
    );
    assert!(!f.object(&hash).exists());

    // An attempt that is dropped before it is ever polled releases the publisher's hold.
    let fourth = b"invented fourth object";
    let files = f.publish(fourth);
    let intent = f.intent(BlobHash::of(fourth));
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    let mut write = f
        .storage
        .retained_write(caller(), store::Lane::Entities, None);
    drop(write.attempt_attached(files, attaching("tsk_fourth")));
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn f15_pinned_readers_and_outbound_hold() {
    let f = Fixture::new(StorageOptions {
        // A paused snapshot must not reach the idle bound on a loaded host.
        snapshot_idle: Duration::from_secs(120),
        // The attachment read is held before its open is acknowledged, while this test
        // retires the object and runs the performer. The hold counts against the 200 ms
        // read admission, which a loaded host can use up (issue 1656). This test is about
        // what a pinned read keeps on disk, not how fast a reader is admitted.
        unbounded_read_admission: true,
        ..StorageOptions::default()
    });
    let readers = f.storage.owner.shared.active_reads.clone();

    // An attachment read, pinned and with no object open.
    let bytes = b"invented object of an attachment read";
    let hash = f.attached("tsk_read", bytes).await;
    let (at_pause, release) = readers.pause_next_reader();
    let read = tokio::spawn({
        let storage = f.storage.clone();
        async move { storage.read_attachment(caller(), "tsk_read", "a.png").await }
    });
    reached(&at_pause).await;
    let intent = f.retire(hash);
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    release.send(()).expect("resume the read");
    let (answer, _permit) = read.await.expect("read task").expect("attachment read");
    assert_eq!(answer, AttachmentRead::Found(bytes.to_vec()));
    assert_eq!(f.settled(intent).await, BlobDeleteOutcome::Deleted);

    // A pooled snapshot whose waiter and handle are dropped while its worker goes on.
    let bytes = b"invented object of a pooled snapshot";
    let hash = f.attached("tsk_snapshot", bytes).await;
    let snapshot = Arc::new(f.storage.snapshot(caller()).await.expect("snapshot"));
    let intent = f.retire(hash);
    let job = Pause::default();
    let (at_job, release) = job.arm();
    let (found, loaded) = mpsc::channel();
    let waiter = tokio::spawn({
        let snapshot = snapshot.clone();
        async move {
            snapshot
                .call(move |view| {
                    job.pass();
                    let read = BlobReferences::new(&view.shared.disk, "p").load_attachment(
                        view.tx,
                        "tsk_snapshot",
                        "a.png",
                    );
                    let _ = found.send(read.ok().flatten());
                    Ok(())
                })
                .await
        }
    });
    reached(&at_job).await;
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    waiter.abort();
    assert!(waiter.await.is_err_and(|error| error.is_cancelled()));
    drop(snapshot);
    use nix::fcntl::FlockArg;
    assert_eq!(
        f.data
            .root()
            .lock(FlockArg::LockExclusiveNonblock)
            .expect_err("the actual worker still holds the directory")
            .kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    release.send(()).expect("resume the worker");
    assert_eq!(
        loaded.recv_timeout(PATIENCE).expect("the worker read on"),
        Some(bytes.to_vec())
    );
    assert_eq!(f.settled(intent).await, BlobDeleteOutcome::Deleted);

    drop(
        f.data
            .root()
            .lock(FlockArg::LockExclusiveNonblock)
            .expect("the worker released the directory"),
    );

    // Live verify, cancelled while its thread is still in front of the first object.
    let hash = f
        .attached("tsk_verify", b"invented object under verify")
        .await;
    let (at_pause, release) = readers.pause_next_reader();
    let cancel = CancellationToken::new();
    let walk = thread::spawn({
        let (data, shared, cancel) = (
            f.data.clone(),
            f.storage.owner.shared.clone(),
            cancel.clone(),
        );
        move || {
            let caller = caller();
            let request = verify::Request {
                caller: &caller,
                admitted_project: "p",
                mode: IntegrityMode::Full,
                blobs: true,
                bounds: verify::Bounds {
                    deadline: Instant::now() + Duration::from_secs(120),
                    expired: Arc::default(),
                    cancel,
                    rows_per_walk: 1024,
                },
                failure: &shared.state,
                active: &shared.active_reads,
                before_finish: None,
                finding_limit: None,
            };
            verify::verify_then(&data, &request, |_| ()).0.stop()
        }
    });
    reached(&at_pause).await;
    let intent = f.retire(hash);
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    cancel.cancel();
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    release.send(()).expect("resume the walk");
    assert_eq!(
        walk.join().expect("verify thread"),
        Some(verify::Stop::Cancelled)
    );
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);
    f.storage.close().await.expect("close invented storage");

    outbound_copies().await;
}

/// A backup and an export, each held before it opens its last live object.
async fn outbound_copies() {
    let f = Fixture::new(StorageOptions::default());
    let workspaces = f.temp.path().join("workspaces");
    fs::create_dir(&workspaces).expect("workspaces");
    fs::create_dir(f.temp.path().join("out")).expect("output parent");
    let output = f.temp.path().join("out/export.tar");

    for export in [false, true] {
        let bytes: &[u8] = if export {
            b"invented object of an export"
        } else {
            b"invented object of a backup"
        };
        let task = if export { "tsk_export" } else { "tsk_backup" };
        let hash = f.attached(task, bytes).await;
        let (copy, staged) = (Pause::default(), Pause::default());
        let (at_copy, resume_copy) = copy.arm();
        let (at_staged, resume_staged) = staged.arm();
        let outbound = thread::spawn({
            let storage = f.storage.clone();
            let (workspaces, output) = (workspaces.clone(), output.clone());
            move || {
                PROBE.set(Some(Box::new(move |at| {
                    match at {
                        Phase::Step("copying a blob") => copy.pass(),
                        Phase::Step("writing the archive") => staged.pass(),
                        _ => {}
                    }
                    Ok(())
                })));
                let exclusion = DeletionExclusion::default();
                let succeeded = if export {
                    let workspaces = crate::data_dir::confined::ConfinedDir::open(&workspaces)
                        .expect("workspaces");
                    storage
                        .export_to(
                            caller(),
                            &exclusion,
                            GENERATION,
                            &workspaces,
                            &output,
                            |_| Ok(()),
                        )
                        .is_ok()
                } else {
                    storage.backup(caller(), &exclusion, GENERATION).is_ok()
                };
                PROBE.take();
                succeeded
            }
        });
        reached(&at_copy).await;
        let intent = f.retire(hash);
        assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
        resume_copy.send(()).expect("resume the copy");
        if export {
            reached(&at_staged).await;
            // The last live read is over: the archive is packed from the staged copy alone.
            assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);
            assert!(!f.object(&hash).exists());
            resume_staged.send(()).expect("resume the archive");
        }
        assert!(
            outbound.join().expect("outbound thread"),
            "export: {export}"
        );
        if export {
            let archive = fs::read(&output).expect("archive");
            assert!(archive.windows(bytes.len()).any(|window| window == bytes));
        } else {
            assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);
        }
    }
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn f15_intent_replay_checks_live_state() {
    let mut f = Fixture::new(StorageOptions::default());
    let broken = |f: &Fixture, unlinked: bool| {
        Arc::new(
            DiskBlobStore::with_remove_hooks(
                f.data.root(),
                move || {
                    if unlinked {
                        Ok(())
                    } else {
                        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into())
                    }
                },
                unlinked,
            )
            .expect("disk store with a removal failure"),
        )
    };
    let stopped = |f: &Fixture, unlinked: bool, intent: u64| {
        let failed = f.submit_delete(broken(f, unlinked), intent).wait();
        assert!(
            matches!(failed, Err(SqliteError::EntityPublication(_))),
            "{failed:?}"
        );
        assert!(!f.done(intent));
    };

    // A stop before the unlink, and one after it and before the completion. The second has no
    // way to tell whether the removal is durable, so the replay looks again.
    for (unlinked, expected) in [
        (false, BlobDeleteOutcome::Deleted),
        (true, BlobDeleteOutcome::Absent),
    ] {
        let bytes = format!("invented object, unlinked {unlinked}");
        let hash = f.disk().put(bytes.as_bytes()).expect("put");
        let intent = f.intent(hash);
        stopped(&f, unlinked, intent);
        assert_eq!(f.object(&hash).exists(), !unlinked);
        f.restart().await;
        assert_eq!(f.perform(intent), expected);
        assert!(f.done(intent));
        assert!(!f.object(&hash).exists());
        assert_eq!(f.perform(intent), BlobDeleteOutcome::AlreadyDone);
    }

    // A registration that arrives between the stop and the replay, whichever side of the unlink.
    for (unlinked, task) in [(false, "tsk_kept"), (true, "tsk_rewritten")] {
        let bytes = format!("invented registered object, unlinked {unlinked}");
        let hash = f.disk().put(bytes.as_bytes()).expect("put");
        let intent = f.intent(hash);
        stopped(&f, unlinked, intent);
        f.restart().await;
        f.attached(task, bytes.as_bytes()).await;
        assert_eq!(f.perform(intent), BlobDeleteOutcome::Retained);
        assert_eq!(
            f.read(task).await,
            AttachmentRead::Found(bytes.into_bytes())
        );
    }

    // A publisher that owns the bytes and has no row yet.
    let owned = b"invented object with a pending owner";
    let hash = f.disk().put(owned).expect("put");
    let intent = f.intent(hash);
    stopped(&f, false, intent);
    let files = f.publish(owned);
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    drop(files);
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);

    // A name with no registration row, in another project. One that cannot be read keeps the
    // file and the intent.
    let named = b"invented named object";
    let hash = f.disk().put(named).expect("put");
    let intent = f.intent(hash);
    let event = |payload: String| {
        move |tx: &Transaction<'_>| -> crate::sqlite::Result<()> {
            tx.execute(
                "INSERT INTO run_events VALUES ('q','run',0,0,'output',?1)",
                params![payload],
            )?;
            Ok(())
        }
    };
    f.write(event(r#"["orch.event.blob.v1"]"#.into()));
    let failed = f.submit_delete(Arc::new(f.disk()), intent).wait();
    assert!(
        matches!(failed, Err(SqliteError::EventCorrupt(_))),
        "{failed:?}"
    );
    assert!(!f.done(intent));
    assert!(f.object(&hash).exists());
    f.write(|tx| {
        tx.execute("DELETE FROM run_events", [])?;
        Ok(())
    });
    f.write(event(format!(r#"["orch.event.blob.v1","{hash}"]"#)));
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Retained);
    assert!(f.object(&hash).exists());

    // A retry row that has lost its chunk rows can name any object, so it keeps every one.
    let unnamed = b"invented object beside a damaged retry row";
    let hash = f.disk().put(unnamed).expect("put");
    let intent = f.intent(hash);
    let header = format!(
        r#"{{"v":2,"refs":{{"sha256":"{}","bytes":70000}}}}"#,
        BlobHash::of(b"invented diagnostic whose chunk rows are gone")
    );
    f.write(move |tx| {
        tx.execute(
            "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error)
             VALUES ('p','tsk_retry',1,0,?1)",
            [header],
        )?;
        Ok(())
    });
    let failed = f.submit_delete(Arc::new(f.disk()), intent).wait();
    assert!(
        matches!(failed, Err(SqliteError::RetryMessageCorrupt(_))),
        "{failed:?}"
    );
    assert!(!f.done(intent));
    assert!(f.object(&hash).exists());
    f.write(|tx| {
        tx.execute("DELETE FROM retry_queue", [])?;
        Ok(())
    });
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);

    // Both stores exceed the previous check's budgets.
    for (rows, payload_bytes) in [(100_001, 0), (65, 1024 * 1024)] {
        let hash = f
            .disk()
            .put(format!("invented object {rows}").as_bytes())
            .expect("put");
        let intent = f.intent(hash);
        f.write(move |tx| {
            tx.execute(
                "INSERT INTO run_events
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 SELECT 'q','many',i,0,'output','{\"x\":\"' || hex(zeroblob(?2)) || '\"}' FROM n",
                params![rows, payload_bytes / 2],
            )?;
            Ok(())
        });
        assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);
        assert!(f.done(intent));
        assert!(!f.object(&hash).exists());
        f.write(|tx| {
            tx.execute("DELETE FROM run_events", [])?;
            Ok(())
        });
    }

    // Something else under the object's name is not the object: it stays, and so does the intent.
    let replaced = b"invented replaced object";
    let hash = f.disk().put(replaced).expect("put");
    let intent = f.intent(hash);
    let other = f.temp.path().join("unrelated");
    fs::write(&other, replaced).expect("unrelated file");
    fs::remove_file(f.object(&hash)).expect("take the object away");
    std::os::unix::fs::symlink(&other, f.object(&hash)).expect("put a link there");
    let refused = f.submit_delete(Arc::new(f.disk()), intent).wait();
    assert!(
        matches!(refused, Err(SqliteError::EntityPublication(_))),
        "{refused:?}"
    );
    assert!(!f.done(intent));
    assert!(fs::symlink_metadata(f.object(&hash)).is_ok());
    assert_eq!(fs::read(&other).expect("unrelated file stays"), replaced);

    // A regular file with other bytes is a replacement as well.
    fs::remove_file(f.object(&hash)).expect("take the link away");
    fs::write(f.object(&hash), b"invented other bytes").expect("put other bytes there");
    let refused = f.submit_delete(Arc::new(f.disk()), intent).wait();
    assert!(
        matches!(
            refused,
            Err(SqliteError::EntityPublication(BlobError::Corrupt(_)))
        ),
        "{refused:?}"
    );
    assert!(!f.done(intent));
    assert_eq!(
        fs::read(f.object(&hash)).expect("replacement stays"),
        b"invented other bytes"
    );
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn f15_retirement_and_replay_require_durability_before_unlink() {
    use crate::sqlite::storage::BlobRetirement;
    use test_support::CommitFault::{CommittedUnknown, RolledBackUnknown};

    const GRACE: i64 = 7 * 24 * 60 * 60 * 1_000;
    const BYTES: &[u8] = b"invented retirement";

    async fn retire(f: &Fixture) -> store::Result<BlobRetirement> {
        loop {
            let result = f
                .storage
                .retire_blob_page(caller(), DeletionExclusion::default(), None, NOW + GRACE)
                .await?;
            if result != BlobRetirement::Checking {
                return Ok(result);
            }
            tokio::task::yield_now().await;
        }
    }

    fn seed(f: &Fixture) -> BlobHash {
        let hash = f.disk().put(BYTES).expect("publish the blob");
        f.write(move |tx| {
            BlobReferences::register_published(tx, "p", &hash, BYTES.len() as i64, NOW)
                .map_err(|error| SqliteError::Unrepresentable(error.to_string()))?;
            tx.execute(
                "UPDATE blobs SET unreferenced_since=?1 WHERE project_id='p' AND sha256=?2",
                params![NOW, hash.to_string()],
            )?;
            Ok(())
        });
        hash
    }

    fn rows(f: &Fixture) -> (i64, i64) {
        let db = open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("read invented retirement state");
        db.query_row(
            "SELECT (SELECT count(*) FROM blobs), (SELECT count(*) FROM intents WHERE done_at IS NULL)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("read registration and pending intent counts")
    }

    let (recorded, observed) = mpsc::channel();
    let f = Fixture::new(StorageOptions {
        writer_commit_probe: Some(Box::new(move |tx| {
            let level: i64 = tx
                .pragma_query_value(None, "synchronous", |row| row.get(0))
                .expect("writer sync level at commit");
            recorded.send(level).expect("record the commit level");
            None
        })),
        ..StorageOptions::default()
    });
    let hash = seed(&f);
    let level = || observed.recv_timeout(PATIENCE).expect("commit level");
    assert_eq!(level(), 1, "registration uses NORMAL");

    // Keep a SQLite-only snapshot pinned across retirement and replay. Its
    // old registration does not grant authority or block a WAL FULL commit.
    let pin = open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open an independent SQLite reader");
    pin.execute_batch("BEGIN").expect("begin old snapshot");
    let registrations = || {
        pin.query_row("SELECT count(*) FROM blobs", [], |row| row.get::<_, i64>(0))
            .expect("read the registered blob")
    };
    assert_eq!(registrations(), 1);
    assert_eq!(
        retire(&f).await.expect("retirement commits"),
        BlobRetirement::Page {
            retired: 1,
            next: None
        }
    );
    assert_eq!(level(), 2, "retirement uses FULL");
    assert_eq!(f.perform(1), BlobDeleteOutcome::Deleted);
    assert_eq!(level(), 2, "the pending intent is resettled at FULL");
    assert_eq!(level(), 1, "completion restores NORMAL");
    assert_eq!(registrations(), 1);
    assert!(!f.object(&hash).exists());
    drop(pin);
    f.storage.close().await.expect("close invented storage");

    // Drive the actual retirement receipt through both unknown-COMMIT cases
    // and the E687 failed-sync seam. Visible rows cannot authorize removal.
    for fault in [Some(CommittedUnknown), Some(RolledBackUnknown), None] {
        let mut f = Fixture::new(StorageOptions::default());
        let hash = seed(&f);
        if let Some(fault) = fault {
            f.commit
                .arm(fault)
                .expect("arm the retirement COMMIT fault");
        } else {
            f.commit.fail_next_sync();
        }
        retire(&f)
            .await
            .expect_err("uncertain retirement cannot succeed");
        let landed = fault == Some(CommittedUnknown);
        let expected = if landed { (0, 1) } else { (1, 0) };
        assert_eq!(rows(&f), expected, "{fault:?}");
        assert_eq!(f.perform(1), BlobDeleteOutcome::Deferred, "{fault:?}");
        assert_eq!(rows(&f), expected, "{fault:?}");
        assert_eq!(
            fs::read(f.object(&hash)).expect("bytes are retained"),
            BYTES
        );

        f.restart().await;
        assert_eq!(rows(&f), expected, "{fault:?}");
        if !landed {
            assert_eq!(
                retire(&f)
                    .await
                    .expect("retire after the rollback and reopen"),
                BlobRetirement::Page {
                    retired: 1,
                    next: None
                }
            );
        }
        assert_eq!(f.perform(1), BlobDeleteOutcome::Deleted, "{fault:?}");
        assert_eq!(rows(&f), (0, 0), "{fault:?}");
        assert!(f.done(1));
        assert!(!f.object(&hash).exists());
        f.storage.close().await.expect("close recovered storage");
    }

    // A prior NORMAL intent is only a nomination. If its replay's FULL
    // settlement cannot be confirmed, keep both the intent and its bytes.
    let mut f = Fixture::new(StorageOptions::default());
    let hash = f.disk().put(BYTES).expect("publish the legacy blob");
    let intent = f.intent(hash);
    f.commit.fail_next_sync();
    submit_blob_delete(&f.storage, caller(), intent, NOW)
        .expect("admit replay")
        .wait()
        .expect_err("the failed replay settlement cannot reach unlink");
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deferred);
    assert_eq!(rows(&f), (0, 1));
    assert_eq!(
        fs::read(f.object(&hash)).expect("legacy bytes are retained"),
        BYTES
    );
    f.restart().await;
    assert_eq!(f.perform(intent), BlobDeleteOutcome::Deleted);
    assert!(f.done(intent));
    assert!(!f.object(&hash).exists());
    f.storage.close().await.expect("close recovered storage");
}

#[tokio::test]
async fn f15_removal_requires_the_current_locked_object_tree() {
    let f = Fixture::new(StorageOptions::default());
    let foreign = Fixture::new(StorageOptions::default());
    let bytes = b"same invented bytes in both directories";
    let local = Arc::new(f.disk());
    let hash = local.put(bytes).expect("publish locally");
    foreign.disk().put(bytes).expect("publish in other store");
    let intent = f.intent(hash);

    assert_eq!(
        f.submit_delete(Arc::new(foreign.disk()), intent)
            .wait()
            .expect("foreign custody defers"),
        BlobDeleteOutcome::Deferred
    );
    assert!(!f.done(intent));

    let blobs = f.data.database_path().with_file_name("blobs");
    let original = blobs.with_file_name("original-blobs");
    fs::rename(&blobs, &original).expect("move the original tree aside");
    let check = || {
        assert_eq!(
            f.submit_delete(Arc::clone(&local), intent)
                .wait()
                .expect("check the captured tree"),
            BlobDeleteOutcome::Deferred
        );
        assert!(!f.done(intent));
    };
    check();

    // Moving the old sha256 directory back under a different blobs directory
    // keeps its inode but is still a replacement of the captured tree.
    fs::create_dir(&blobs).expect("create replacement parent");
    fs::rename(original.join("sha256"), blobs.join("sha256")).expect("move the original leaf");
    check();
    assert_eq!(
        fs::read(f.object(&hash)).expect("retained local bytes"),
        bytes
    );
    fs::rename(blobs.join("sha256"), original.join("sha256")).expect("return the original leaf");
    fs::rename(&blobs, blobs.with_file_name("replacement-blobs")).expect("park replacement");
    fs::rename(&original, &blobs).expect("restore the original tree");

    let tree = blobs.join("sha256");
    let moved_tree = blobs.join("original-sha256");
    fs::rename(&tree, &moved_tree).expect("move the original leaf aside");
    fs::create_dir(&tree).expect("create a different sha256 directory");
    check();
    fs::rename(&tree, blobs.join("replacement-sha256")).expect("park replacement leaf");
    fs::rename(&moved_tree, &tree).expect("restore the original leaf");

    assert_eq!(
        f.submit_delete(local, intent)
            .wait()
            .expect("check the restored tree"),
        BlobDeleteOutcome::Deleted
    );
    assert!(f.done(intent));
    assert!(!f.object(&hash).exists());
    assert_eq!(
        fs::read(foreign.object(&hash)).expect("foreign bytes stayed"),
        bytes
    );
}

#[tokio::test]
async fn f15_intent_endpoints_bound_retirement_and_replay() {
    use crate::sqlite::{intents::INTENT_ENDPOINTS, storage::BlobRetirement};
    use std::sync::atomic::AtomicUsize;

    const HISTORY: i64 = 100_002;
    const GRACE: i64 = 7 * 24 * 60 * 60 * 1_000;
    const BYTES: &[u8] = b"invented retirement amid retained intent history";
    let steps = Arc::new(AtomicUsize::new(0));
    let observed = steps.clone();
    let f = Fixture::new(StorageOptions {
        writer_setup: Some(Box::new(move |db| {
            db.progress_handler(
                1,
                Some(move || {
                    observed.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
            .expect("observe VM work on the real writer");
        })),
        ..StorageOptions::default()
    });
    let hash = f.disk().put(BYTES).expect("publish invented object");
    f.write(move |tx| {
        let payload = serde_json::to_string(&IntentPayload::BlobDelete {
            hash: BlobHash::of(b"unrelated invented history").to_string(),
        })
        .expect("encode the historical intent");
        tx.execute(
            "WITH RECURSIVE ids(id) AS (
                 SELECT 1 UNION ALL SELECT id+1 FROM ids WHERE id<?1
             )
             INSERT INTO intents(project_id,id,kind,payload,created_at,done_at)
             SELECT 'p',id,'blob.delete',?2,0,CASE WHEN id%2=0 THEN 1 END FROM ids",
            params![HISTORY, payload],
        )?;
        tx.execute(
            "INSERT INTO projects VALUES ('other','other','synthetic-other','active',0,1)",
            [],
        )?;
        tx.execute(
            "INSERT INTO intents(project_id,id,kind,payload,created_at)
             VALUES ('other',0,'blob.delete',?1,0),('other',9223372036854775807,'blob.delete',?1,0)",
            [&payload],
        )?;
        tx.execute("INSERT INTO counters VALUES ('p','intent',?1)", [HISTORY])?;
        let mut plan = tx.prepare(&format!("EXPLAIN QUERY PLAN {INTENT_ENDPOINTS}"))?;
        let details = plan
            .query_map(["p"], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            details
                .iter()
                .filter(|line| line.contains("SEARCH intents USING COVERING INDEX")
                    && line.contains("(project_id=?)"))
                .count(),
            2,
            "{details:?}"
        );
        let endpoints = |project| {
            tx.query_row(INTENT_ENDPOINTS, [project], |row| {
                Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?))
            })
        };
        assert_eq!(endpoints("p")?, (Some(1), Some(HISTORY)));
        assert_eq!(endpoints("empty")?, (None, None));
        assert_eq!(endpoints("other")?, (Some(0), Some(i64::MAX)));
        BlobReferences::register_published(tx, "p", &hash, BYTES.len() as i64, NOW)
            .map_err(|error| SqliteError::Unrepresentable(error.to_string()))?;
        tx.execute(
            "UPDATE blobs SET unreferenced_since=?1 WHERE project_id='p' AND sha256=?2",
            params![NOW, hash.to_string()],
        )?;
        Ok(())
    });
    steps.store(0, Ordering::Relaxed);
    let page = loop {
        let page = f
            .storage
            .retire_blob_page(caller(), DeletionExclusion::default(), None, NOW + GRACE)
            .await
            .expect("retire amid a large mixed history");
        if page != BlobRetirement::Checking {
            break page;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(
        page,
        BlobRetirement::Page {
            retired: 1,
            next: None
        }
    );
    let retirement_steps = steps.swap(0, Ordering::Relaxed);
    assert_eq!(f.perform((HISTORY + 1) as u64), BlobDeleteOutcome::Deleted);
    let replay_steps = steps.load(Ordering::Relaxed);
    assert!(
        retirement_steps < 5_000 && replay_steps < 5_000,
        "retirement: {retirement_steps} VM callbacks, replay: {replay_steps}"
    );
    assert!(f.done((HISTORY + 1) as u64));
    assert!(!f.object(&hash).exists());
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn f15_queued_replay_releases_client_lifetime_and_drains_with_root_locked() {
    use crate::data_dir::{DataDirError, Holder, LockKind};

    let f = Fixture::new(StorageOptions::default());
    let hash = f.disk().put(b"invented queued replay").expect("publish");
    let intent = f.intent(hash);
    let path = f.object(&hash);
    let Fixture {
        storage,
        data,
        temp,
        ..
    } = f;
    drop(data);
    let writer = storage.owner.writer.clone();
    let ends = writer
        .begin_blob_names(None)
        .expect("admit the naming start")
        .wait()
        .expect("settle the naming start")
        .expect("ends below the ceiling");
    let check = storage
        .read_settled(caller(), move |view| {
            use super::super::blob_delete::names::{Candidate, Check};
            let mut check = Check::new(
                ends,
                Arc::new(vec![Candidate {
                    id: intent as i64,
                    hash,
                }]),
            )
            .expect("allocate the deletion observation");
            check.read(view.tx)?;
            Ok(Arc::new(check))
        })
        .await
        .expect("observe the pending hash before queueing");
    let pause = Pause::default();
    let (entered, release) = pause.arm();
    let held = writer
        .submit(Lane::Maintenance, None, move |_| {
            pause.pass();
            Ok(())
        })
        .expect("admit the writer hold");
    reached(&entered).await;
    let replay = super::super::blob_delete::submit_covered_blob_delete(
        &storage,
        caller(),
        intent,
        NOW,
        Some(check),
    )
    .expect("queue covered replay");
    drop(replay);
    drop(storage);
    assert!(matches!(
        writer.submit(Lane::Maintenance, None, |_| Ok(())),
        Err(SqliteError::WriterClosed)
    ));

    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let acquire = || DataDir::acquire_existing(&temp.path().join("data"), &holder);
    assert!(matches!(acquire(), Err(DataDirError::Held(_))));
    assert!(path.exists());

    release.send(()).expect("release writer");
    held.wait().expect("held writer commits");
    let deadline = Instant::now() + PATIENCE;
    writer
        .ended_by(deadline)
        .await
        .expect("writer drains and ends");
    let reopened = loop {
        match acquire() {
            Ok(data) => break data,
            Err(DataDirError::Held(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(error) => panic!("data-directory lock did not release: {error}"),
        }
    };
    let db = open_connection(&reopened, ConnectionRole::Reader, Synchronous::Normal)
        .expect("read drained state");
    let done_at: Option<i64> = db
        .query_row(
            "SELECT done_at FROM intents WHERE project_id='p' AND id=?1",
            [intent as i64],
            |row| row.get(0),
        )
        .expect("read the queued intent");
    assert_eq!(done_at, Some(NOW));
    assert!(!path.exists());
}
