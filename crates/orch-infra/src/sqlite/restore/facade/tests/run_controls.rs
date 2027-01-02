//! R100's `--stop-runs` and `--assume-stopped` over a process table that records
//! every call. The pids are invented and nothing is observed or signalled.
use super::*;
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::sync::Mutex;

const REPLACED_PID: u32 = 4_000_001;
const BACKUP_PID: u32 = 4_000_002;
const THIRD_PID: u32 = 4_000_003;
const UNREADABLE_PID: u32 = 4_000_004;
const START: &str = "linux:synthetic:10";

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Stops {
    #[default]
    End,
    Fail,
    /// The answer says stopped and the process is still there.
    Survive,
}

#[derive(Default)]
struct Table {
    live: Mutex<BTreeMap<u32, String>>,
    surviving_groups: BTreeSet<u32>,
    observed: Mutex<Vec<u32>>,
    signalled: Mutex<Vec<(u32, String)>>,
    stops: Mutex<Stops>,
    fail_observe: Option<u32>,
    fail_prepare: Option<u32>,
    fail_stop: Option<u32>,
    after_stop: Option<Box<dyn Fn() + Send + Sync>>,
}

impl Table {
    fn with(pids: &[u32]) -> Arc<Self> {
        let table = Arc::new(Self::default());
        for pid in pids {
            table
                .live
                .lock()
                .expect("the table")
                .insert(*pid, START.into());
        }
        table
    }

    fn signalled(&self) -> Vec<u32> {
        let signalled = self.signalled.lock().expect("the table");
        signalled
            .iter()
            .map(|(pid, start)| {
                assert_eq!(start, START, "signalled under another identity");
                *pid
            })
            .collect()
    }

    fn alive(&self) -> Vec<u32> {
        self.live
            .lock()
            .expect("the table")
            .keys()
            .copied()
            .collect()
    }
}

impl Processes for Arc<Table> {
    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        self.observed.lock().expect("the table").push(pid);
        if self.fail_observe == Some(pid) {
            return Err(orch_core::Error::other("synthetic: observation failed"));
        }
        self.live
            .lock()
            .expect("the table")
            .get(&pid)
            .map(|start| ProcessStart::from_recorded(start))
            .transpose()
    }

    fn group_remains(&self, pid: u32, start: &str) -> orch_core::Result<bool> {
        assert_eq!(start, START);
        Ok(self.surviving_groups.contains(&pid))
    }

    fn prepare_stop(&self, identity: &ProcessIdentity) -> orch_core::Result<PreparedStop<'_>> {
        if self.fail_prepare == Some(identity.pid) {
            return Err(orch_core::Error::other("synthetic: preparation failed"));
        }
        let identity = identity.clone();
        Ok(Box::new(move || {
            self.signalled
                .lock()
                .expect("the table")
                .push((identity.pid, identity.start.as_str().into()));
            if self.fail_stop == Some(identity.pid) {
                return Err(orch_core::Error::other("synthetic: exit unconfirmed"));
            }
            match *self.stops.lock().expect("the table") {
                Stops::End => {
                    self.live.lock().expect("the table").remove(&identity.pid);
                    if let Some(after_stop) = &self.after_stop {
                        after_stop();
                    }
                    Ok(IdentifiedStop::Stopped)
                }
                Stops::Fail => Err(orch_core::Error::other("synthetic: exit unconfirmed")),
                Stops::Survive => Ok(IdentifiedStop::Stopped),
            }
        }))
    }
}

/// Record `pid` for `run` through the storage port, so that its detail and its
/// `local` column agree. `None` records nothing.
fn recording(run: &'static str, pid: Option<u32>) -> Work {
    Box::new(move |u| {
        let record = u.get(EntityKind::Run, run)?.expect("the run");
        let Entity::Run(mut found) = record.entity else {
            panic!("not a run");
        };
        found.pid = pid;
        found.process_start = pid.map(|_| START.into());
        u.update(Entity::Run(found), record.revision)?;
        Ok(())
    })
}

/// A second run of the project, which holds no lease.
fn another(id: &'static str, pid: u32) -> Work {
    Box::new(move |u| {
        let mut run = make_run();
        run.id = id.into();
        run.attempt = 2;
        run.pid = Some(pid);
        run.process_start = Some(START.into());
        u.create(Entity::Run(Box::new(run)))?;
        Ok(())
    })
}

/// Change the live state alone, after the backup was made.
async fn change_replaced(fixture: &Fixture, work: Work) {
    let data = Arc::new(DataDir::acquire(&fixture.data_dir, &holder()).expect("the lock"));
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("the storage");
    write(&storage, work).await;
    storage.close().await.expect("a closed storage");
}

fn restore(
    fixture: &Fixture,
    table: &Arc<Table>,
    stop_runs: bool,
    assumed: &[&str],
    consent: Consent<'_>,
) -> Result<Done> {
    let holder = holder();
    let place = fixture.place(&holder);
    let mut session = Session::open(&place)?.with_run_controls(
        stop_runs,
        assumed.iter().map(|run| (*run).to_owned()).collect(),
    );
    session.processes = Box::new(table.clone());
    session.restore_agreed(
        &place,
        &fixture.backup,
        &mut |_| Ok(()),
        consent,
        &mut |_, _| Ok(true),
    )
}

/// The live database is byte for byte as it was, and nothing was staged.
#[track_caller]
fn unchanged(fixture: &Fixture, before: &[u8], result: Result<Done>, reason: &str) {
    fixture.assert_refused(before, result, reason);
}

#[tokio::test]
async fn stop_runs_signals_only_the_identity_that_the_replaced_state_records() {
    // The backup records another live process, which the replaced state does not.
    let fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let table = Table::with(&[REPLACED_PID, BACKUP_PID, THIRD_PID]);

    let done = restore(&fixture, &table, true, &["run_backup"], Consent::Flag);

    done.expect("the restore");
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(table.alive(), [BACKUP_PID, THIRD_PID]);
    let observed = table.observed.lock().expect("the table");
    assert!(!observed.contains(&THIRD_PID), "{observed:?}");
}

#[tokio::test]
async fn a_process_that_only_the_backup_records_is_never_signalled() {
    let fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    for stop_runs in [false, true] {
        let table = Table::with(&[BACKUP_PID]);
        let refused = restore(&fixture, &table, stop_runs, &[], Consent::Flag);
        unchanged(
            &fixture,
            &before,
            refused,
            "process 4000002 of run \"run_backup\", recorded in the backup, is alive",
        );
        assert_eq!(table.signalled(), [0_u32; 0]);
    }

    // With a live replaced process too, nothing is signalled for a restore that
    // the backup's process refuses.
    let table = Table::with(&[REPLACED_PID, BACKUP_PID]);
    let refused = restore(&fixture, &table, true, &[], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        refused,
        "recorded in the backup, is alive",
    );
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn assume_stopped_lets_only_the_named_run_pass() {
    let mut fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    fixture.change_backup(&records_run("run_test1", REPLACED_PID));
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID, BACKUP_PID]);

    let refused = restore(&fixture, &table, false, &["run_backup"], Consent::Flag);
    let message = refused.expect_err("one run is not named").to_string();
    assert!(message.contains("\"run_test1\""), "{message}");
    assert!(!message.contains("\"run_backup\""), "{message}");
    assert_eq!(fs::read(fixture.live()).expect("the live database"), before);

    restore(
        &fixture,
        &table,
        false,
        &["run_backup", "run_test1"],
        Consent::Flag,
    )
    .expect("both runs are named");
    assert_eq!(table.signalled(), [0_u32; 0]);
    assert_eq!(table.alive(), [REPLACED_PID, BACKUP_PID]);
}

#[tokio::test]
async fn assume_stopped_refuses_a_named_replaced_only_run() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    unchanged(
        &fixture,
        &before,
        restore(&fixture, &table, false, &["run_test1"], Consent::Flag),
        "process 4000001 of run \"run_test1\", recorded in the database to be replaced, is alive; use --stop-runs",
    );
    assert!(table.signalled().is_empty());
}

#[tokio::test]
async fn combined_flags_stop_the_shared_identity_and_waive_the_backup_remainder() {
    let fixture = Fixture::with(Some(Box::new(|unit| {
        recording("run_test1", Some(REPLACED_PID))(unit)?;
        another("run_backup", BACKUP_PID)(unit)
    })))
    .await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID, BACKUP_PID]);
    let names = ["run_test1", "run_backup"];
    let refusal = restore(&fixture, &table, false, &names, Consent::Flag);
    let message = refusal
        .expect_err("a shared identity still refuses")
        .to_string();
    assert!(message.contains("run_test1"), "{message}");
    assert!(message.contains("--stop-runs"), "{message}");
    assert!(!message.contains("run_backup"), "{message}");
    assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
    assert!(table.signalled().is_empty());

    restore(&fixture, &table, true, &names, Consent::Flag).expect("both controls apply");
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(table.alive(), [BACKUP_PID]);
}

#[tokio::test]
async fn the_same_run_name_with_distinct_identities_only_waives_the_backup_identity() {
    let fixture = Fixture::with(Some(recording("run_test1", Some(BACKUP_PID)))).await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID, BACKUP_PID]);
    let names = ["run_test1"];
    unchanged(
        &fixture,
        &before,
        restore(&fixture, &table, false, &names, Consent::Flag),
        "process 4000001 of run \"run_test1\", recorded in the database to be replaced",
    );
    assert!(table.signalled().is_empty());
    restore(&fixture, &table, true, &names, Consent::Flag).expect("the backup identity is waived");
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(table.alive(), [BACKUP_PID]);
}

#[tokio::test]
async fn restored_history_never_gains_signal_authority_across_two_restores() {
    let fixture = Fixture::with(Some(recording("run_test1", Some(BACKUP_PID)))).await;
    change_replaced(&fixture, recording("run_test1", None)).await;
    let table = Table::with(&[BACKUP_PID]);
    let names = ["run_test1"];
    let first = restore(&fixture, &table, false, &names, Consent::Flag)
        .expect("a named backup-only process can remain alive");
    assert!(table.signalled().is_empty());

    let without_process = Table::with(&[]);
    for first_pass in [true, false] {
        let before = fs::read(fixture.live()).expect("the restored database");
        unchanged(
            &fixture,
            &before,
            restore(&fixture, &table, true, &names, Consent::Flag),
            "process 4000002 of run \"run_test1\" is alive, but the database to be replaced has no active local lease",
        );
        assert!(table.signalled().is_empty());
        if first_pass {
            // A second restore while no process matches also preserves the
            // original history and ends the backup's lease.
            let second = restore(&fixture, &without_process, true, &names, Consent::Flag)
                .expect("restore when the recorded process is absent");
            assert_ne!(first.lineage, second.lineage);
        }
    }
    assert!(without_process.signalled().is_empty());
}

#[tokio::test]
async fn every_live_process_is_named_with_the_state_that_records_it() {
    let fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    let table = Table::with(&[BACKUP_PID]);
    let message = restore(&fixture, &table, false, &[], Consent::Flag)
        .expect_err("a live process")
        .to_string();
    for origin in ["database to be replaced", "backup"] {
        let named =
            format!("process 4000002 of run \"run_backup\", recorded in the {origin}, is alive");
        assert!(message.contains(&named), "{message}");
    }
}

#[tokio::test]
async fn a_name_that_no_run_record_holds_is_refused() {
    let fixture = Fixture::new().await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[]);
    let refused = restore(&fixture, &table, false, &["run_nowhere"], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        refused,
        "--assume-stopped names run \"run_nowhere\", which neither state records",
    );
}

#[tokio::test]
async fn a_process_that_both_states_record_is_stopped_once() {
    let fixture = Fixture::with(Some(recording("run_test1", Some(REPLACED_PID)))).await;
    let table = Table::with(&[REPLACED_PID]);
    restore(&fixture, &table, true, &[], Consent::Flag).expect("the restore");
    assert_eq!(table.signalled(), [REPLACED_PID]);
}

#[tokio::test]
async fn a_declined_restore_signals_nothing() {
    let fixture = Fixture::with(Some(recording("run_test1", Some(REPLACED_PID)))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    let refused = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || Ok(false)),
    );
    unchanged(&fixture, &before, refused, "not confirmed");
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn nothing_is_signalled_when_the_checked_state_changes_under_the_question() {
    let fixture = Fixture::with(Some(recording("run_test1", Some(REPLACED_PID)))).await;
    let table = Table::with(&[REPLACED_PID, THIRD_PID]);
    let refused = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || {
            fixture.change_live(
                "UPDATE daemon_config SET revision=revision+1 WHERE key='project-directory'",
            );
            Ok(true)
        }),
    );
    let message = refused.expect_err("the records changed").to_string();
    assert!(message.contains("nothing was stopped"), "{message}");
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn a_changed_backup_blob_after_consent_refuses_before_any_signal() {
    let fixture = Fixture::with(Some(Box::new(|u| {
        let mut task = make_task();
        task.id = "tsk_blob".into();
        task.description = "z".repeat(70_000);
        u.create(Entity::Task(Box::new(task)))?;
        Ok(())
    })))
    .await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let (name, _, _) = fixture
        .files
        .iter()
        .find(|(name, _, _)| name.starts_with("blobs/"))
        .expect("a listed blob from storage");
    let blob = fixture.backup.join(name);
    let before = fs::read(fixture.live()).expect("the live database");
    let mut bytes = fs::read(&blob).expect("the listed blob");
    bytes[0] ^= 1;
    let table = Table::with(&[REPLACED_PID]);
    let result = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || {
            write_file(&blob, &bytes);
            Ok(true)
        }),
    );
    unchanged(&fixture, &before, result, name);
    assert!(table.signalled().is_empty());
    assert_eq!(table.alive(), [REPLACED_PID]);
}

#[tokio::test]
async fn an_invalid_backup_folder_after_consent_refuses_before_any_signal() {
    let mut fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let invalid = fixture.backup.with_file_name("backup\ninvalid");
    fs::rename(&fixture.backup, &invalid).expect("the invented backup can be renamed");
    fixture.backup = invalid;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    let mut answered = false;
    let result = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || {
            answered = true;
            Ok(true)
        }),
    );
    assert!(answered);
    unchanged(&fixture, &before, result, "the backup directory's name");
    assert!(table.signalled().is_empty());
    assert_eq!(table.alive(), [REPLACED_PID]);
}

#[tokio::test]
async fn an_invalid_migration_ledger_refuses_before_any_signal() {
    let mut fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    fixture.change_backup("DELETE FROM schema_migrations WHERE version=1");
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    let mut answered = false;
    let result = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || {
            answered = true;
            Ok(true)
        }),
    );
    assert!(answered);
    assert_admission_refused(
        &fixture,
        &before,
        &table,
        result,
        "schema_migrations disagrees with user_version",
    );
}

#[tokio::test]
async fn an_incomplete_registered_blob_set_refuses_before_any_signal() {
    let mut fixture = Fixture::with(Some(Box::new(|u| {
        let mut task = make_task();
        task.id = "tsk_blob".into();
        task.description = "z".repeat(70_000);
        u.create(Entity::Task(Box::new(task)))?;
        Ok(())
    })))
    .await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let index = fixture
        .files
        .iter()
        .position(|(name, _, _)| name.starts_with("blobs/"))
        .expect("a listed blob from storage");
    let (name, _, _) = fixture.files.remove(index);
    let blob = fixture.backup.join(name);
    let shard = blob.parent().expect("the blob shard");
    fs::remove_file(&blob).expect("remove the fixture blob");
    fs::remove_dir(shard).expect("remove the empty second-level shard");
    fs::remove_dir(shard.parent().expect("the first-level shard"))
        .expect("remove the empty first-level shard");
    fixture.write_manifest();
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);

    let result = restore(&fixture, &table, true, &[], Consent::Flag);

    assert_admission_refused(
        &fixture,
        &before,
        &table,
        result,
        "the copied blobs are not the registered ones",
    );
}

#[tokio::test]
async fn a_cleanup_refusal_precedes_any_signal() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    // Exercise a real sweep refusal without a mount or any process outside the fixture.
    let mut leftover = fixture
        .data_dir
        .join("restore-staging-0123456789abcdef0123456789abcdef");
    for _ in 0..64 {
        leftover.push("child");
    }
    fs::create_dir_all(&leftover).expect("a staging tree beyond the sweep's descriptor bound");
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);

    let result = restore(&fixture, &table, true, &[], Consent::Flag);

    assert_admission_refused(
        &fixture,
        &before,
        &table,
        result,
        "directory descriptor bound reached",
    );
    assert!(leftover.is_dir());
}

#[tokio::test]
async fn a_backup_that_changes_during_stop_refuses_and_names_the_stopped_group() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let backup = fixture.backup.join("orch.db");
    let before = fs::read(fixture.live()).expect("the live database");
    let mut table = Table::with(&[REPLACED_PID]);
    Arc::get_mut(&mut table).expect("the only owner").after_stop = Some(Box::new(move || {
        change(&backup, "DELETE FROM schema_migrations WHERE version=1");
    }));

    let result = restore(&fixture, &table, true, &[], Consent::Flag);

    let message = result.expect_err("the source changed").to_string();
    assert!(
        message.contains("orch.db differs from the manifest"),
        "{message}"
    );
    assert!(
        message.contains("already stopped: process group 4000001"),
        "{message}"
    );
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
    assert!(!fixture.data_dir.join(marker::NAME).exists());
}

#[tokio::test]
async fn a_staged_blob_that_changes_during_stop_is_never_installed() {
    let fixture = Fixture::with(Some(Box::new(|u| {
        let mut task = make_task();
        task.id = "tsk_blob".into();
        task.description = "z".repeat(70_000);
        u.create(Entity::Task(Box::new(task)))?;
        Ok(())
    })))
    .await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let (name, _, _) = fixture
        .files
        .iter()
        .find(|(name, _, _)| name.starts_with("blobs/"))
        .expect("a listed blob from storage");
    let name = name.clone();
    let root = fixture.data_dir.clone();
    let before = fs::read(fixture.live()).expect("the live database");
    let mut table = Table::with(&[REPLACED_PID]);
    Arc::get_mut(&mut table).expect("the only owner").after_stop = Some(Box::new(move || {
        write_file(&staging_directory(&root).join(&name), b"synthetic corrupt");
    }));

    let result = restore(&fixture, &table, true, &[], Consent::Flag);

    let message = result.expect_err("the staged blob changed").to_string();
    assert!(message.contains("differs from the manifest"), "{message}");
    assert!(
        message.contains("already stopped: process group 4000001"),
        "{message}"
    );
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
    assert!(!fixture.data_dir.join(marker::NAME).exists());
}

#[track_caller]
fn assert_admission_refused(
    fixture: &Fixture,
    before: &[u8],
    table: &Table,
    result: Result<Done>,
    reason: &str,
) {
    let message = result.expect_err(reason).to_string();
    assert!(message.contains(reason), "{reason}: {message}");
    assert!(table.signalled().is_empty(), "{message}");
    assert_eq!(table.alive(), [REPLACED_PID]);
    assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
    assert!(!fixture.data_dir.join(marker::NAME).exists());
}

#[tokio::test]
async fn a_substituted_candidate_directory_is_neither_installed_nor_removed() {
    for (boundary, archive) in [
        (StageBoundary::Created, false),
        (StageBoundary::Created, true),
        (StageBoundary::Handoff, false),
        (StageBoundary::Handoff, true),
    ] {
        let fixture = Fixture::new().await;
        change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
        let table = Table::with(&[REPLACED_PID]);
        let before = fs::read(fixture.live()).expect("the live database");
        let holder = holder();
        let place = fixture.place(&holder);
        let mut session = Session::open(&place)
            .expect("the stopped restore session")
            .with_run_controls(true, Vec::new());
        session.processes = Box::new(table.clone());

        let data = fixture.data_dir.clone();
        let original = data.join("held-original");
        let seen = Arc::new(Mutex::new(None));
        let replacement = seen.clone();
        let moved = original.clone();
        session.after_stage = Some(Box::new(move |point, staged| {
            if point != boundary {
                return;
            }
            let path = if archive {
                data.join("backups").join(&staged.pre_restore)
            } else {
                data.join(&staged.directory)
            };
            fs::rename(&path, &moved).expect("move the invented directory aside");
            fs::create_dir(&path).expect("substitute an invented directory");
            for entry in fs::read_dir(&moved).expect("the original directory") {
                let entry = entry.expect("an original member");
                fs::rename(entry.path(), path.join(entry.file_name()))
                    .expect("transfer the same staged members");
            }
            *replacement.lock().expect("the substitute path") =
                Some((fs::metadata(&path).expect("the substitute").ino(), path));
        }));

        let result = session.restore_agreed(
            &place,
            &fixture.backup,
            &mut |_| Ok(()),
            Consent::Flag,
            &mut |_, _| Ok(true),
        );
        if boundary == StageBoundary::Created {
            assert_admission_refused(&fixture, &before, &table, result, "identity changed");
        } else {
            let message = result.expect_err("the directory changed").to_string();
            assert!(message.contains("identity changed"), "{message}");
            assert!(
                message.contains("already stopped: process group 4000001"),
                "{message}"
            );
            assert_eq!(table.signalled(), [REPLACED_PID]);
            assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
            assert!(!fixture.data_dir.join(marker::NAME).exists());
        }
        let (inode, path) = seen
            .lock()
            .expect("the substitute path")
            .take()
            .expect("staging completed");
        assert_eq!(
            fs::metadata(&path).expect("the substitute remains").ino(),
            inode
        );
        assert!(original.is_dir());
        if !archive {
            assert!(path.join("orch.db").is_file());
        }
    }
}

#[tokio::test]
async fn a_nested_staged_mount_refuses_before_any_signal_and_at_handoff() {
    use std::sync::atomic::{AtomicBool, Ordering};

    for appears_at_handoff in [false, true] {
        let fixture = Fixture::new().await;
        change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
        let before = fs::read(fixture.live()).expect("the live database");
        let mut table = Table::with(&[REPLACED_PID]);
        let mount = Arc::new(AtomicBool::new(!appears_at_handoff));
        let after_stop = mount.clone();
        Arc::get_mut(&mut table).expect("the only owner").after_stop = Some(Box::new(move || {
            after_stop.store(true, Ordering::Relaxed);
        }));

        let holder = holder();
        let place = fixture.place(&holder);
        let mut session = Session::open(&place)
            .expect("the stopped restore session")
            .with_run_controls(true, Vec::new());
        session.processes = Box::new(table.clone());
        session.staged_mount_probe = Some(Box::new(move |name| {
            // The blob store's sha256 directory is below the top-level blobs
            // member. Simulate the no-cross-mount open refusing this descent.
            if name == "sha256" && mount.load(Ordering::Relaxed) {
                return Err(io::Error::other("synthetic staged mount crossing"));
            }
            Ok(())
        }));
        let result = session.restore_agreed(
            &place,
            &fixture.backup,
            &mut |_| Ok(()),
            Consent::Flag,
            &mut |_, _| Ok(true),
        );

        if appears_at_handoff {
            let message = result.expect_err("the staged mount changed").to_string();
            assert!(
                message.contains("synthetic staged mount crossing"),
                "{message}"
            );
            assert!(
                message.contains("already stopped: process group 4000001"),
                "{message}"
            );
            assert_eq!(table.signalled(), [REPLACED_PID]);
            assert_eq!(fs::read(fixture.live()).expect("the live database"), before);
            assert!(!fixture.data_dir.join(marker::NAME).exists());
        } else {
            assert_admission_refused(
                &fixture,
                &before,
                &table,
                result,
                "synthetic staged mount crossing",
            );
        }
    }
}

#[tokio::test]
async fn consent_to_a_valid_backup_stops_the_local_group_and_installs() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let mut table = Table::with(&[REPLACED_PID]);
    let data = fixture.data_dir.clone();
    let admitted_inode = Arc::new(Mutex::new(None));
    let seen = admitted_inode.clone();
    Arc::get_mut(&mut table).expect("the only owner").after_stop = Some(Box::new(move || {
        let staged = staging_directory(&data).join("orch.db");
        *seen.lock().expect("the captured inode") =
            Some(fs::metadata(staged).expect("the staged database").ino());
    }));
    let done = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || {
            assert!(table.signalled().is_empty());
            Ok(true)
        }),
    )
    .expect("the confirmed restore");
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert!(table.alive().is_empty());
    assert_eq!(done.ended_leases, Some(1));
    assert_eq!(
        *admitted_inode.lock().expect("the captured inode"),
        Some(
            fs::metadata(fixture.live())
                .expect("the installed database")
                .ino()
        ),
        "the restore installs the database staged before the signal"
    );
}

fn staging_directory(root: &Path) -> PathBuf {
    let mut entries = fs::read_dir(root)
        .expect("the data directory")
        .map(|entry| entry.expect("a directory entry"))
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("restore-staging-")
        });
    let staging = entries
        .next()
        .expect("staging is complete before the first signal");
    assert!(entries.next().is_none(), "exactly one staging directory");
    staging.path()
}

#[tokio::test]
async fn stop_refusal_names_every_live_blocker_across_both_states() {
    let fixture = Fixture::with(Some(Box::new(|u| {
        another("run_backup", BACKUP_PID)(u)?;
        recording("run_test1", Some(REPLACED_PID))(u)
    })))
    .await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    change_replaced(&fixture, another("run_no_lease", THIRD_PID)).await;
    change_replaced(&fixture, another("run_observation_failed", UNREADABLE_PID)).await;
    change_replaced(&fixture, recording("run_test1", Some(BACKUP_PID))).await;
    fixture.change_live(&records_run("run_test1", REPLACED_PID));
    let before = fs::read(fixture.live()).expect("the live database");
    let mut table = Table::with(&[REPLACED_PID, BACKUP_PID, THIRD_PID]);
    Arc::get_mut(&mut table)
        .expect("the only owner")
        .fail_observe = Some(UNREADABLE_PID);
    let result = restore(&fixture, &table, true, &[], Consent::Flag);
    let message = result.as_ref().expect_err("the live blockers").to_string();
    for blocker in [
        "process 4000001 of run \"run_test1\" is alive, but the database to be replaced has inline run detail that disagrees",
        "process 4000001 of run \"run_test1\", recorded in the backup, is alive",
        "process 4000002 of run \"run_backup\", recorded in the backup, is alive",
        "process 4000003 of run \"run_no_lease\" is alive, but the database to be replaced has no active local lease",
        "the process of run \"run_observation_failed\" cannot be checked (PID 4000004, recorded in the database to be replaced)",
    ] {
        assert!(message.contains(blocker), "{blocker}: {message}");
    }
    unchanged(&fixture, &before, result, "cannot be signalled");
    assert!(table.signalled().is_empty());
}

#[tokio::test]
async fn a_stop_that_is_not_confirmed_refuses_the_restore() {
    for (stops, reason) in [
        (
            Stops::Fail,
            "could not be stopped: synthetic: exit unconfirmed",
        ),
        (Stops::Survive, "is still alive after the stop"),
    ] {
        let fixture = Fixture::with(Some(recording("run_test1", Some(REPLACED_PID)))).await;
        let before = fs::read(fixture.live()).expect("the live database");
        let table = Table::with(&[REPLACED_PID]);
        *table.stops.lock().expect("the table") = stops;
        let refused = restore(&fixture, &table, true, &[], Consent::Flag);
        unchanged(&fixture, &before, refused, reason);
    }
}

#[tokio::test]
async fn a_reused_pid_is_neither_refused_nor_signalled() {
    let fixture = Fixture::with(Some(another("run_both", REPLACED_PID))).await;
    let table = Table::with(&[]);
    table
        .live
        .lock()
        .expect("the table")
        .insert(REPLACED_PID, "linux:synthetic:11".into());
    restore(&fixture, &table, true, &[], Consent::Flag).expect("the restore");
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn a_record_whose_detail_does_not_agree_is_never_signalled() {
    let fixture = Fixture::with(Some(recording("run_test1", Some(BACKUP_PID)))).await;
    // The column alone names another process than the record's document does.
    fixture.change_live(&records_run("run_test1", REPLACED_PID));
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    let refused = restore(&fixture, &table, true, &[], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        refused,
        "process 4000001 of run \"run_test1\" is alive, but the database to be replaced has inline run detail that disagrees",
    );
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn an_offered_or_foreign_lease_never_authorizes_a_stop() {
    for sql in [
        "UPDATE leases SET state='offered' WHERE run_id='run_test1'",
        "UPDATE leases SET lineage='synthetic-old' WHERE run_id='run_test1'",
        "UPDATE leases SET worker_id='synthetic-remote' WHERE run_id='run_test1'",
    ] {
        let fixture = Fixture::new().await;
        change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
        fixture.change_live(sql);
        let before = fs::read(fixture.live()).expect("the live database");
        let table = Table::with(&[REPLACED_PID]);
        unchanged(
            &fixture,
            &before,
            restore(&fixture, &table, true, &["run_test1"], Consent::Flag),
            "process 4000001 of run \"run_test1\" is alive, but the database to be replaced has no active local lease",
        );
        assert!(table.signalled().is_empty());
    }
}

#[tokio::test]
async fn an_out_of_line_detail_refusal_names_the_run() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    fixture.change_live(
        "UPDATE entity_details SET detail=NULL, detail_bytes=65537
         WHERE project_id='p' AND family='run' AND entity_key='run_test1'",
    );
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    unchanged(
        &fixture,
        &before,
        restore(&fixture, &table, true, &[], Consent::Flag),
        "process 4000001 of run \"run_test1\" is alive, but the database to be replaced cannot authorize a stop without verified inline run detail",
    );
    assert!(table.signalled().is_empty());
}

#[tokio::test]
async fn a_retry_cannot_waive_remaining_members_of_a_current_local_group() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Arc::new(Table {
        surviving_groups: BTreeSet::from([REPLACED_PID]),
        ..Table::default()
    });
    for stop_runs in [false, true] {
        unchanged(
            &fixture,
            &before,
            restore(&fixture, &table, stop_runs, &["run_test1"], Consent::Flag),
            "process group 4000001 of run \"run_test1\" still has members without its verified leader",
        );
        assert!(table.signalled().is_empty());
    }
}

#[tokio::test]
async fn preparation_precedes_signals_and_partial_stops_are_named() {
    let fixture = Fixture::new().await;
    let holder = holder();
    let place = fixture.place(&holder);
    let targets = [("run_first", REPLACED_PID), ("run_second", BACKUP_PID)].map(|(run, pid)| {
        (
            run.to_owned(),
            ProcessIdentity {
                pid,
                start: ProcessStart::from_recorded(START).expect("a synthetic process start"),
            },
        )
    });
    let mut session = Session::open(&place).expect("the restore locks");

    let mut table = Table::with(&[REPLACED_PID, BACKUP_PID]);
    Arc::get_mut(&mut table)
        .expect("the only owner")
        .fail_prepare = Some(BACKUP_PID);
    session.processes = Box::new(table.clone());
    let error = session
        .stop(&targets)
        .expect_err("preparation fails")
        .to_string();
    assert!(
        error.contains("group 4000002 of run \"run_second\""),
        "{error}"
    );
    assert!(table.signalled().is_empty());

    let mut table = Table::with(&[REPLACED_PID, BACKUP_PID]);
    Arc::get_mut(&mut table).expect("the only owner").fail_stop = Some(BACKUP_PID);
    session.processes = Box::new(table.clone());
    let error = session
        .stop(&targets)
        .expect_err("second stop fails")
        .to_string();
    assert!(
        error.contains("group 4000002 of run \"run_second\""),
        "{error}"
    );
    assert!(
        error.contains("already stopped: process group 4000001 of run \"run_first\""),
        "{error}"
    );
    assert_eq!(table.signalled(), [REPLACED_PID, BACKUP_PID]);
    assert_eq!(table.alive(), [BACKUP_PID]);
}

/// TV-3 with D-1: the group is stopped and the restore goes on to set the held
/// finish of that run aside.
#[tokio::test]
async fn a_stopped_run_continues_into_the_custody_of_its_held_finish() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    hold(&fixture, "run_test1");
    let live_spool = fixture.data_dir.join("spool/finish");
    let held_bytes: Vec<_> = tree(&live_spool).into_values().collect();
    let table = Table::with(&[REPLACED_PID]);

    let done = restore(&fixture, &table, true, &[], Consent::Flag).expect("the restore");

    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert!(
        matches!(
            &done.held_finishes,
            Some(HeldFinishes::Listed { finishes, .. }) if finishes.len() == 1
        ),
        "{:?}",
        done.held_finishes
    );
    assert!(!live_spool.exists());
    let archived = fixture.data_dir.join("backups").join(&done.pre_restore);
    let archived_bytes: Vec<_> = tree(&archived.join("spool/finish")).into_values().collect();
    assert_eq!(archived_bytes, held_bytes);
    let saved = Connection::open(archived.join("orch.db")).expect("the replaced database");
    assert!(
        saved
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM leases WHERE run_id='run_test1' AND state='active')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .expect("the replaced lease")
    );
    let task_status: String = saved
        .query_row("SELECT status FROM tasks WHERE id='tsk_test1'", [], |row| {
            row.get(0)
        })
        .expect("the replaced task");
    assert_eq!(task_status, TaskStatus::InProgress.to_string());
}

#[tokio::test]
async fn an_error_object_that_changes_during_stop_refuses_and_names_the_stopped_group() {
    use crate::data_dir::spool::{FinishPolicy, FinishRecordV2, FinishSpool};

    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    spool_directory(&fixture.data_dir);
    let root = ConfinedDir::open(&fixture.data_dir).expect("the data directory");
    let spool = FinishSpool::open(&root).expect("the spool");
    let error = spool
        .write_error("synthetic failure")
        .expect("an error object");
    let object = fixture
        .data_dir
        .join("spool/error-blobs/objects")
        .join(&error.hash);
    spool
        .write_checked(&FinishRecordV2 {
            project: "p".into(),
            run: "run_test1".into(),
            task: "tsk_test1".into(),
            agent: "agt_test1".into(),
            lineage: "synthetic".into(),
            epoch: 1,
            status: RunStatus::Failed,
            finished_at: "2026-11-28T00:00:00Z".into(),
            result: None,
            error: Some(error),
            error_kind: None,
            tokens: None,
            usage: Default::default(),
            last_event_number: None,
            event_gaps: Vec::new(),
            policy: FinishPolicy {
                attempt: 1,
                max_attempts: 1,
                task_autonomous: false,
                remote_controlled: false,
                approval_policy: None,
                completion_override: None,
                local_accounting: true,
                runtime_ms: 0,
                remove_workspace: false,
                now_ms: 0,
                retry: None,
            },
        })
        .expect("a held finish with an error object");
    assert!(matches!(
        held::inventory(&root),
        HeldFinishes::Listed { finishes, .. } if finishes.len() == 1
    ));
    let fingerprint = held::fingerprint(&root).expect("the finish fingerprint");
    let before = fs::read(fixture.live()).expect("the live database");
    let mut table = Table::with(&[REPLACED_PID]);
    Arc::get_mut(&mut table).expect("the only owner").after_stop = Some(Box::new(move || {
        write_file(&object, b"synthetic corrupt");
    }));
    let result = restore(&fixture, &table, true, &[], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        result,
        "already stopped: process group 4000001 of run \"run_test1\"",
    );
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(held::fingerprint(&root), Some(fingerprint));
    assert!(matches!(
        held::inventory(&root),
        HeldFinishes::Listed { finishes, failed_check: 1, .. } if finishes.is_empty()
    ));
}

/// The `local` column of `run` records the process `pid`.
fn records_run(run: &str, pid: u32) -> String {
    format!("{} WHERE id='{run}'", records(pid, START))
}
