use super::{export::UNADMITTED, *};
use crate::{
    data_dir::{
        DataDirError, Holder, LockKind,
        backup::restore::manifest::archive::pack::{LINK_FAULT, LINKED_SYNC_FAULT},
        confined::{ConfinedDir, OWNED_DIR_FAULT, OWNED_DIR_ROLLBACK_FAULT, OwnedDirStep},
        destination::DestinationFault,
    },
    sqlite::{
        BackupRefusal, BackupRefused, DeletionExclusion, ExportBackup, ExportRefusal,
        ExportRefused, FailureSource,
        backup::{COPIED, ExportReport, NOTICE, PROBE, Phase, standalone},
        migrations::DiskSpace,
        test_support::hook_next_export,
    },
};
use orch_core::store::Principal;
use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// A synthetic stored id.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

struct Fixture {
    temp: tempfile::TempDir,
    data: Arc<DataDir>,
    workspaces: ConfinedDir,
    exclusion: DeletionExclusion,
}

impl Fixture {
    fn new() -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        super::super::migrations::migrate(&data, &mut writer).unwrap();
        writer
            .execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .unwrap();
        drop(writer);
        fs::create_dir(temp.path().join("out")).unwrap();
        fs::create_dir(temp.path().join("workspaces")).unwrap();
        Self {
            workspaces: ConfinedDir::open(&temp.path().join("workspaces")).unwrap(),
            data: Arc::new(data),
            temp,
            exclusion: DeletionExclusion::default(),
        }
    }

    fn open(&self) -> SqliteStorage {
        SqliteStorage::open(self.data.clone(), StorageOptions::default()).unwrap()
    }

    fn output(&self) -> PathBuf {
        self.temp.path().join("out/export.tar")
    }

    fn backups(&self) -> Vec<String> {
        fs::read_dir(self.data.database_path().with_file_name("backups"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    /// The export, and the lines it was given to show.
    fn export(
        &self,
        storage: &SqliteStorage,
        principal: Principal,
        to: &Path,
    ) -> (
        std::result::Result<ExportReport, ExportRefused>,
        Vec<String>,
    ) {
        let mut lines = Vec::new();
        let caller = Caller {
            project: "p".into(),
            principal,
        };
        let result = storage.export_to(
            caller,
            &self.exclusion,
            GENERATION,
            &self.workspaces,
            to,
            |line| {
                lines.push(line.to_owned());
                Ok(())
            },
        );
        (result, lines)
    }
}

fn owner() -> Principal {
    Principal::Owner {
        identity: "synthetic".into(),
    }
}

fn owner_caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: owner(),
    }
}

fn refused(why: ExportRefusal) -> ExportRefused {
    ExportRefused {
        why,
        backup_removed: true,
        backup_name: None,
    }
}

/// The ext family shares one magic value; XFS and Btrfs have their own.
fn host_proves_durability(dir: &Path) -> bool {
    let magic = nix::sys::statfs::statfs(dir).unwrap().filesystem_type().0;
    matches!(magic, 0xef53 | 0x58465342 | 0x9123683e)
}

#[test]
fn the_owner_gets_the_archive_and_the_backup_only_where_durability_is_unproven() {
    let f = Fixture::new();
    let storage = f.open();
    let (result, lines) = f.export(&storage, owner(), &f.output());
    let report = result.unwrap();
    assert_eq!(lines, [NOTICE]);
    assert_eq!(fs::metadata(f.output()).unwrap().len(), report.bytes);
    if host_proves_durability(f.temp.path()) {
        assert_eq!(report.backup, ExportBackup::Removed);
        assert_eq!(report.notice(), None);
        assert_eq!(f.backups(), [""; 0]);
    } else {
        let ExportBackup::Retained { name } = &report.backup else {
            panic!("{report:?}")
        };
        assert_eq!(f.backups(), std::slice::from_ref(name));
        assert_eq!(report.notice(), Some(crate::sqlite::backup::KEPT_NOTICE));
    }
}

#[test]
fn unsupported_link_after_unnamed_admission_preserves_typed_refusal_and_cleanup_evidence() {
    use std::io::ErrorKind;

    for kind in [ErrorKind::Unsupported, ErrorKind::PermissionDenied] {
        let f = Fixture::new();
        let storage = f.open();
        LINK_FAULT.set(Some(kind));
        let (result, lines) = f.export(&storage, owner(), &f.output());
        assert_eq!(LINK_FAULT.take(), None, "reached the exclusive link");
        assert_eq!(lines, [NOTICE]);
        let refusal = result.unwrap_err();
        assert!(refusal.backup_removed);
        assert!(!f.output().exists());
        if kind == ErrorKind::Unsupported {
            assert_eq!(refusal.why, DestinationFault::UnsupportedLink.into());
            assert!(
                refusal
                    .why
                    .to_string()
                    .contains("export to a local disk, then copy")
            );
        } else {
            assert_eq!(refusal.why, ExportRefusal::Failed);
        }
        assert!(refusal.backup_name.is_none());
        assert!(f.backups().is_empty());
    }
}

#[test]
fn initial_mkdir_failure_distinguishes_clean_rollback_failed_remove_and_failed_sync() {
    for rollback_fault in [
        None,
        Some(OwnedDirStep::Remove),
        Some(OwnedDirStep::RemovalSync),
    ] {
        let f = Fixture::new();
        let storage = f.open();
        OWNED_DIR_FAULT.set(Some(OwnedDirStep::ParentSync));
        OWNED_DIR_ROLLBACK_FAULT.set(rollback_fault);
        let (result, _) = f.export(&storage, owner(), &f.output());
        let refusal = result.unwrap_err();
        assert_eq!(OWNED_DIR_FAULT.take(), None);
        assert_eq!(OWNED_DIR_ROLLBACK_FAULT.take(), None);
        assert_eq!(refusal.why, ExportRefusal::Failed);
        assert_eq!(refusal.backup_removed, rollback_fault.is_none());
        assert!(!f.output().exists());
        match rollback_fault {
            Some(OwnedDirStep::Remove) => assert_eq!(f.backups(), [refusal.backup_name.unwrap()]),
            Some(OwnedDirStep::RemovalSync) => {
                assert!(refusal.backup_name.unwrap().ends_with("-export"));
                assert!(f.backups().is_empty());
            }
            _ => {
                assert!(refusal.backup_name.is_none());
                assert!(f.backups().is_empty());
            }
        }
    }
}

#[test]
fn anyone_but_the_owner_is_refused_before_anything_is_looked_at() {
    let f = Fixture::new();
    let storage = f.open();
    let worker = Principal::Worker {
        identity: "synthetic".into(),
    };
    // A destination that would itself refuse shows that it was never opened.
    let (result, lines) = f.export(&storage, worker, &f.temp.path().join("absent/name"));
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::NotOwner));
    assert_eq!(lines, [""; 0]);
    assert_eq!(f.backups(), [""; 0]);
}

#[test]
fn a_destination_inside_the_data_directory_is_refused_before_the_notice_and_the_backup() {
    let f = Fixture::new();
    let storage = f.open();
    let backups = f.data.database_path().with_file_name("backups");
    symlink(backups, f.temp.path().join("shortcut")).unwrap();
    let (result, lines) = f.export(&storage, owner(), &f.temp.path().join("shortcut/name"));
    assert_eq!(
        result.unwrap_err(),
        refused(ExportRefusal::Destination(DestinationFault::InsideData))
    );
    assert_eq!(lines, [""; 0]);
    assert_eq!(f.backups(), [""; 0]);
}

#[test]
fn a_latched_writer_refuses_the_export() {
    let f = Fixture::new();
    let storage = f.open();
    storage.failure_state().latch(
        FailureSource::Reader,
        crate::sqlite::FatalCause::SqliteCorrupt,
    );
    let (result, lines) = f.export(&storage, owner(), &f.output());
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::Unavailable));
    assert_eq!(lines, [""; 0]);
    assert!(!f.output().exists());
}

#[test]
fn damage_that_the_export_finds_in_a_live_page_latches_the_writer_as_a_tool() {
    let f = Fixture::new();
    drop(f.open());
    // A table that no open reads, so only the export meets the damage.
    crate::sqlite::corrupt_root_page(&f.data, "context_entries");
    let storage = f.open();
    assert_eq!(storage.failure_state().failure(), None);
    let (result, _) = f.export(&storage, owner(), &f.output());
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::Unavailable));
    let failure = storage.failure_state().failure().expect("latched");
    assert_eq!(failure.source, FailureSource::Tool);
    assert!(!f.output().exists());
    assert_eq!(f.backups(), [""; 0]);
}

/// The two ways in which a stop reaches the storage.
#[derive(Debug, Clone, Copy)]
enum StopRoute {
    /// The writer's part of the ordered stop, without a close.
    WriterEnd,
    /// A bounded close.
    Close,
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// The `operation` and `step` of each warning given on this thread.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Step<'a>(&'a mut Vec<String>);
        impl tracing::field::Visit for Step<'_> {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if matches!(field.name(), "operation" | "step") {
                    self.0.push(value.to_owned());
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        event.record(&mut Step(&mut self.0.lock().unwrap()));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// `close_by` with a bound that a held call outlasts, and what it warned of.
/// Every test that reaches this warning comes through here: `tracing` caches a
/// warning's interest, and a thread with no subscriber that reaches it first can
/// silence it for the others.
async fn close_over_a_held_call(storage: &SqliteStorage) -> (bool, Vec<String>) {
    let warnings = Warnings::default();
    let _capture = tracing::subscriber::set_default(warnings.clone());
    let bound = Instant::now() + Duration::from_millis(100);
    let complete = storage.close_by(bound).await;
    let warned = warnings.0.lock().unwrap().clone();
    (complete, warned)
}

async fn until(what: &str, mut reached: impl FnMut() -> bool) {
    let deadline = Instant::now() + TEST_WAIT;
    while !reached() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The storage's workers have ended, and with them their holds on the directory.
fn workers_ended(storage: &SqliteStorage) -> bool {
    let thread = storage.owner.thread.lock().unwrap();
    thread.as_ref().is_some_and(|thread| thread.is_finished())
}

/// A call on its own thread, held where it first reaches one phase.
struct Held<T = std::result::Result<ExportReport, ExportRefused>> {
    release: std::sync::mpsc::Sender<()>,
    call: std::thread::JoinHandle<T>,
    /// Every step it asked for, in order.
    steps: Arc<Mutex<Vec<&'static str>>>,
}

impl Held {
    /// An export of the owner.
    fn start(
        storage: &SqliteStorage,
        exclusion: DeletionExclusion,
        workspaces: ConfinedDir,
        output: PathBuf,
        point: Phase,
        sync_fault: bool,
    ) -> Self {
        let storage = storage.clone();
        Self::hold(point, sync_fault, move || {
            storage.export_to(
                owner_caller(),
                &exclusion,
                GENERATION,
                &workspaces,
                &output,
                |_| Ok(()),
            )
        })
    }
}

impl<T: Send + 'static> Held<T> {
    fn hold(point: Phase, sync_fault: bool, call: impl FnOnce() -> T + Send + 'static) -> Self {
        let (held, reached) = std::sync::mpsc::channel();
        let (release, resume) = std::sync::mpsc::channel::<()>();
        let steps = Arc::new(Mutex::new(Vec::new()));
        let call = std::thread::spawn({
            let steps = steps.clone();
            move || {
                if sync_fault {
                    LINKED_SYNC_FAULT.set(Some(nix::libc::EIO));
                }
                let mut hold = Some((held, resume));
                PROBE.set(Some(Box::new(move |at| {
                    if let Phase::Step(step) = at {
                        steps.lock().unwrap().push(step);
                    }
                    if at == point
                        && let Some((held, resume)) = hold.take()
                    {
                        held.send(()).unwrap();
                        resume
                            .recv_timeout(TEST_WAIT)
                            .map_err(std::io::Error::other)?;
                    }
                    Ok(())
                })));
                let result = call();
                PROBE.take();
                result
            }
        });
        reached
            .recv_timeout(TEST_WAIT)
            .expect("the call reached the phase");
        Self {
            release,
            call,
            steps,
        }
    }

    /// The result, and the steps asked for since the hold.
    fn release(self) -> (T, Vec<&'static str>) {
        let before = self.steps.lock().unwrap().len();
        self.release.send(()).unwrap();
        let result = self.call.join().unwrap();
        let after = self.steps.lock().unwrap().split_off(before);
        (result, after)
    }
}

/// Where the export is held while the storage is stopped.
#[derive(Debug, Clone, Copy)]
enum HeldAt {
    /// Everything is staged; the link is not admitted.
    BeforeAdmission,
    /// The link is admitted and not yet made.
    LinkAdmitted,
    /// The archive is at the name and not yet synced.
    Linked,
    /// As `Linked`, and the sync then fails.
    LinkedSyncFails,
}

/// The stop returns incomplete and names the step; only the export then holds
/// the directory; and the directory is free as soon as the export has settled.
async fn stop_while_an_export_is_held(at: HeldAt, route: StopRoute) {
    let Fixture {
        temp,
        data,
        workspaces,
        exclusion,
    } = Fixture::new();
    let path = temp.path().join("data");
    let output = temp.path().join("out/export.tar");
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    // From here only the storage and its export hold the directory.
    let holds = Arc::downgrade(&data);
    drop(data);
    let (point, step) = match at {
        HeldAt::BeforeAdmission => (Phase::BeforeLink, "checking the floors"),
        HeldAt::LinkAdmitted => (Phase::LinkAdmitted, "linking the archive"),
        HeldAt::Linked | HeldAt::LinkedSyncFails => {
            (Phase::Linked, "syncing the published archive")
        }
    };
    let sync_fault = matches!(at, HeldAt::LinkedSyncFails);
    let held = Held::start(
        &storage,
        exclusion,
        workspaces,
        output.clone(),
        point,
        sync_fault,
    );
    let published = matches!(at, HeldAt::Linked | HeldAt::LinkedSyncFails);
    assert_eq!(output.exists(), published, "{at:?}");

    let other = ConfinedDir::open(&temp.path().join("workspaces")).unwrap();
    let second = || {
        storage.export_to(
            Caller {
                project: "p".into(),
                principal: owner(),
            },
            &DeletionExclusion::default(),
            GENERATION,
            &other,
            &temp.path().join("out/second.tar"),
            |_| panic!("a refused export gave its notice"),
        )
    };
    let case = format!("{at:?} {route:?}");
    // No export waits for another's turn.
    assert_eq!(
        second().unwrap_err(),
        refused(ExportRefusal::Busy),
        "{case}"
    );
    if matches!(route, StopRoute::WriterEnd) {
        let now = Instant::now();
        let ended = storage.end_writer_by(now, now + TEST_WAIT).await;
        assert!(ended.is_some(), "the writer did not end: {case}");
    }
    let (complete, warned) = close_over_a_held_call(&storage).await;
    assert!(!complete, "closed over an export: {case}");
    assert_eq!(warned, ["export", step], "{case}");
    assert_eq!(
        storage.owner.exports.pending(),
        Some(("export", step)),
        "{case}"
    );

    until("the storage's workers", || workers_ended(&storage)).await;
    assert_eq!(holds.strong_count(), 1, "the export alone: {case}");
    assert!(
        matches!(
            DataDir::acquire(&path, &holder()),
            Err(DataDirError::Held(_))
        ),
        "{case}"
    );

    let (result, after) = held.release();
    assert_eq!(holds.strong_count(), 0, "{case}");
    let reacquired = DataDir::acquire(&path, &holder()).expect("free at once after settlement");
    drop(reacquired);
    let backups = || fs::read_dir(path.join("backups")).unwrap().count();
    // Only the link's refused admission is asked for after the seal.
    let asked: &[&str] = match at {
        HeldAt::BeforeAdmission => &["linking the archive"],
        _ => &[],
    };
    assert_eq!(after, asked, "{case}");
    match at {
        HeldAt::BeforeAdmission => {
            // The held call returned into the link's admission, which refused.
            assert_eq!(
                result.unwrap_err(),
                refused(ExportRefusal::Stopped),
                "{case}"
            );
            assert!(!output.exists(), "{case}");
            assert_eq!(backups(), 0, "{case}");
        }
        HeldAt::LinkAdmitted | HeldAt::Linked => {
            let report = result.unwrap();
            assert_eq!(fs::metadata(&output).unwrap().len(), report.bytes);
            assert!(!matches!(
                report.backup,
                ExportBackup::PublicationUnconfirmed { .. }
            ));
        }
        HeldAt::LinkedSyncFails => {
            let report = result.unwrap();
            assert_eq!(fs::metadata(&output).unwrap().len(), report.bytes);
            assert!(
                matches!(report.backup, ExportBackup::PublicationUnconfirmed { .. }),
                "{case}: {report:?}"
            );
            assert_eq!(backups(), 1, "{case}");
        }
    }
    assert_eq!(storage.owner.exports.pending(), None);
    // The stop stays: a later export is refused although none runs.
    assert_eq!(
        second().unwrap_err(),
        refused(ExportRefusal::Unavailable),
        "{case}"
    );
    await_test_result(&storage, "close after the export", storage.close())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_stop_that_wins_before_the_link_ends_the_export() {
    for route in [StopRoute::WriterEnd, StopRoute::Close] {
        stop_while_an_export_is_held(HeldAt::BeforeAdmission, route).await;
    }
}

#[tokio::test]
async fn a_stop_after_the_link_is_admitted_waits_for_the_publication() {
    for route in [StopRoute::WriterEnd, StopRoute::Close] {
        stop_while_an_export_is_held(HeldAt::LinkAdmitted, route).await;
    }
}

#[tokio::test]
async fn a_stop_after_the_link_keeps_the_archive_and_waits_for_the_settlement() {
    for route in [StopRoute::WriterEnd, StopRoute::Close] {
        stop_while_an_export_is_held(HeldAt::Linked, route).await;
        stop_while_an_export_is_held(HeldAt::LinkedSyncFails, route).await;
    }
}

/// R139: the warning at the deadline names the call as well as its step, where
/// export and backup share the step and at the check of the write-ahead log that
/// comes before the keeper.
#[tokio::test]
async fn a_stop_at_its_deadline_names_the_export_or_the_backup_and_its_step() {
    const WAL: &str = "checking the write-ahead log";
    const COPY: &str = "copying the database";
    // Each call is held where it asks for `held_at`, which is not yet recorded,
    // so the step before it is the pending one.
    for (operation, held_at, pending) in [
        ("export", "opening the keeper", WAL),
        ("backup", "opening the keeper", WAL),
        ("export", "finishing the copy", COPY),
        ("backup", "finishing the copy", COPY),
    ] {
        let case = format!("{operation} at {pending}");
        let Fixture {
            temp,
            data,
            workspaces,
            exclusion,
        } = Fixture::new();
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        drop(data);
        let output = temp.path().join("out/export.tar");

        // The turn has served the other call first, and keeps nothing of it.
        PROBE.set(Some(Box::new(|at| match at {
            Phase::Step("opening the keeper") => Err(std::io::Error::other("synthetic")),
            _ => Ok(()),
        })));
        if operation == "export" {
            let other = storage.backup(owner_caller(), &exclusion, GENERATION);
            assert_eq!(other.unwrap_err().why, BackupRefusal::Failed, "{case}");
        } else {
            let other = storage.export_to(
                owner_caller(),
                &exclusion,
                GENERATION,
                &workspaces,
                &output,
                |_| Ok(()),
            );
            assert_eq!(other.unwrap_err().why, ExportRefusal::Failed, "{case}");
        }
        PROBE.take();
        assert_eq!(storage.owner.exports.pending(), None, "{case}");

        let held = Held::hold(Phase::Step(held_at), false, {
            let (storage, output) = (storage.clone(), output.clone());
            move || {
                if operation == "export" {
                    let result = storage.export_to(
                        owner_caller(),
                        &exclusion,
                        GENERATION,
                        &workspaces,
                        &output,
                        |_| Ok(()),
                    );
                    result.map(drop) == Err(refused(ExportRefusal::Stopped))
                } else {
                    backup_with_room(&storage, &exclusion)
                        == Err(BackupRefused {
                            why: BackupRefusal::Stopped,
                            left: None,
                        })
                }
            }
        });
        let (complete, warned) = close_over_a_held_call(&storage).await;
        assert!(!complete, "closed over a call: {case}");
        assert_eq!(warned, [operation, pending], "{case}");

        let (refused_as_unavailable, after) = held.release();
        assert!(refused_as_unavailable, "{case}");
        assert!(after.is_empty(), "a new step after the seal: {after:?}");
        assert_eq!(storage.owner.exports.pending(), None, "{case}");
        assert!(!output.exists(), "{case}");
        let backups = temp.path().join("data/backups");
        assert_eq!(fs::read_dir(backups).unwrap().count(), 0, "{case}");
        await_test_result(&storage, "close after the call", storage.close())
            .await
            .unwrap();
    }
}

/// A filesystem with room above R85's floor, whatever the runner's disk holds.
fn room() -> std::io::Result<DiskSpace> {
    Ok(DiskSpace {
        total: 100 << 30,
        available: 6 << 30,
    })
}

/// The owner's backup through the production copy, with its measurements
/// scripted.
fn backup_with_room(
    storage: &SqliteStorage,
    exclusion: &DeletionExclusion,
) -> std::result::Result<String, BackupRefused> {
    storage.backup_with(owner_caller(), exclusion, GENERATION, |job| {
        standalone::run_with(job, room)
    })
}

/// `call` on its own thread, held where it has the turn and is not admitted.
fn hold_unadmitted<T: Send + 'static>(
    call: impl FnOnce() -> T + Send + 'static,
) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<T>) {
    let (held, reached) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel::<()>();
    let call = std::thread::spawn(move || {
        UNADMITTED.set(Some(Box::new(move || {
            held.send(()).unwrap();
            resume.recv_timeout(TEST_WAIT).unwrap();
        })));
        call()
    });
    reached
        .recv_timeout(TEST_WAIT)
        .expect("the call has the turn");
    (release, call)
}

/// R139: holding the turn is not a pending call. A call that has it and then
/// meets the seal is refused without being admitted, so a deadline in between
/// warns of nothing: no empty names, and not the call that had the turn before.
#[tokio::test]
async fn a_turn_taken_without_admission_is_not_warned_of() {
    for reused in [false, true] {
        for operation in ["export", "backup"] {
            let case = format!("{operation}, reused: {reused}");
            let f = Arc::new(Fixture::new());
            let storage = f.open();
            if reused {
                backup_with_room(&storage, &f.exclusion).expect(&case);
            }
            let backups = f.backups();

            let (release, call) = hold_unadmitted({
                let (storage, f) = (storage.clone(), f.clone());
                move || {
                    if operation == "export" {
                        let (result, lines) = f.export(&storage, owner(), &f.output());
                        result == Err(refused(ExportRefusal::Unavailable)) && lines.is_empty()
                    } else {
                        backup_with_room(&storage, &f.exclusion)
                            == Err(BackupRefused {
                                why: BackupRefusal::Unavailable,
                                left: None,
                            })
                    }
                }
            });
            let (complete, warned) = close_over_a_held_call(&storage).await;
            assert!(!complete, "closed over a held turn: {case}");
            assert_eq!(warned, [""; 0], "{case}");
            assert_eq!(storage.owner.exports.pending(), None, "{case}");

            release.send(()).unwrap();
            assert!(call.join().unwrap(), "{case}");
            assert_eq!(storage.owner.exports.pending(), None, "{case}");
            assert_eq!(f.backups(), backups, "{case}");
            assert!(!f.output().exists(), "{case}");
            await_test_result(&storage, "close after the call", storage.close())
                .await
                .unwrap();
        }
    }
}

/// R139: a close that waits for the turn is given it when the call before it
/// ends, and keeps it until it next runs. It is neither an export nor a backup,
/// and the call that ended has left nothing to name.
#[tokio::test]
async fn a_close_waiter_that_has_the_turn_is_not_warned_of() {
    let f = Fixture::new();
    let storage = f.open();
    // A call that unwinds out leaves no record either, and the turn serves on.
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        storage.backup_with(owner_caller(), &f.exclusion, GENERATION, |_| {
            panic!("synthetic panic in place of the copy")
        })
    }));
    assert!(unwound.is_err());
    assert_eq!(storage.owner.exports.pending(), None);

    let held = Held::hold(Phase::Step("finishing the copy"), false, {
        let (storage, exclusion) = (storage.clone(), f.exclusion.clone());
        move || backup_with_room(&storage, &exclusion)
    });
    // First in line for the turn, and not run again until the end.
    let mut waiter = std::pin::pin!(storage.owner.exports.settled());
    assert!(futures::poll!(waiter.as_mut()).is_pending());
    let (result, _) = held.release();
    result.expect("no stop had begun");
    assert_eq!(storage.owner.exports.pending(), None);

    let (complete, warned) = close_over_a_held_call(&storage).await;
    assert!(!complete, "the waiter has the turn");
    assert_eq!(warned, [""; 0]);

    waiter.await;
    await_test_result(&storage, "close after the waiter", storage.close())
        .await
        .unwrap();
}

/// Register one blob, so that an export has a payload to copy.
fn seed_blob(f: &Fixture) {
    let bytes = b"synthetic attachment";
    let hash = crate::blob::DiskBlobStore::open(f.data.root())
        .unwrap()
        .put(bytes)
        .unwrap()
        .to_string();
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .execute(
            "INSERT INTO blobs VALUES ('p',?1,?2,'disk',0,NULL)",
            rusqlite::params![hash, bytes.len() as i64],
        )
        .unwrap();
}

/// The steps up to the link, as a healthy export with one blob first asks them.
const STEPS_TO_THE_LINK: [&str; 30] = [
    "opening the destination",
    "checking the write-ahead log",
    "opening the keeper",
    "attaching the keeper to the log",
    "giving the notice",
    "measuring the filesystems",
    "waiting for blob deletion",
    "opening the source",
    "creating the backup",
    "pinning the source",
    "checking the source",
    "checking the stored retries",
    "measuring the space",
    "copying the database",
    "finishing the copy",
    "checking the copy",
    "checking the blob references",
    "copying a blob",
    "hashing the database",
    "syncing the backup",
    "publishing the backup",
    "reading the backup back",
    "writing the archive",
    "measuring room for the archive",
    "staging the archive",
    "writing an archive member",
    "syncing the archive",
    "reading the archive back",
    "checking the floors",
    "linking the archive",
];

#[test]
fn a_stop_ends_the_export_at_whichever_step_comes_next() {
    let run = |stop_at: Option<&'static str>| {
        let f = Fixture::new();
        seed_blob(&f);
        let storage = f.open();
        let asked = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        PROBE.set(Some(Box::new({
            let (asked, storage) = (asked.clone(), storage.clone());
            move |at| {
                if let Phase::Step(step) = at {
                    asked.borrow_mut().push(step);
                    if stop_at == Some(step) {
                        storage.owner.exports.seal();
                    }
                }
                Ok(())
            }
        })));
        let (result, lines) = f.export(&storage, owner(), &f.output());
        PROBE.take();
        let asked = asked.take();
        (f, result, lines, asked)
    };

    let (_f, result, _, mut asked) = run(None);
    result.unwrap();
    asked.dedup();
    assert_eq!(asked, STEPS_TO_THE_LINK);

    for (index, step) in STEPS_TO_THE_LINK.into_iter().enumerate() {
        let (f, result, lines, mut asked) = run(Some(step));
        assert_eq!(
            result.unwrap_err(),
            refused(ExportRefusal::Stopped),
            "{step}"
        );
        asked.dedup();
        assert_eq!(asked, STEPS_TO_THE_LINK[..=index], "{step}");
        let noticed = index > 4;
        assert_eq!(!lines.is_empty(), noticed, "{step}");
        assert!(!f.output().exists(), "{step}");
        assert_eq!(f.backups(), [""; 0], "{step}");
    }
}

/// The writer goes while the keeper is being set up: the export is refused and
/// neither the database nor its log is changed.
#[tokio::test]
async fn a_stop_during_the_keeper_setup_refuses_the_export_and_changes_no_file() {
    for step in ["opening the keeper", "attaching the keeper to the log"] {
        let Fixture {
            temp,
            data,
            workspaces,
            exclusion,
        } = Fixture::new();
        let main = data.database_path();
        let wal = main.with_file_name("orch.db-wal");
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        drop(data);
        let output = temp.path().join("out/export.tar");
        let held = Held::start(
            &storage,
            exclusion,
            workspaces,
            output.clone(),
            Phase::Step(step),
            false,
        );
        let (complete, _) = close_over_a_held_call(&storage).await;
        assert!(!complete, "closed over an export");
        until("the storage's workers", || workers_ended(&storage)).await;
        let before = (fs::read(&main).unwrap(), fs::read(&wal).unwrap());

        let (result, after) = held.release();
        assert_eq!(
            result.unwrap_err(),
            refused(ExportRefusal::Stopped),
            "{step}"
        );
        assert!(after.is_empty(), "a new step after the seal: {after:?}");
        assert_eq!(
            (fs::read(&main).unwrap(), fs::read(&wal).unwrap()),
            before,
            "{step}"
        );
        assert!(!output.exists(), "{step}");
        let backups = temp.path().join("data/backups");
        assert_eq!(fs::read_dir(backups).unwrap().count(), 0, "{step}");
    }
}

/// What is recorded as lost on the storage once the close has begun.
#[derive(Debug, Clone, Copy)]
enum Loss {
    Nothing,
    /// A fatal observation latched.
    Latch,
    /// A refusal on the memory ledger, with nothing latched.
    Memory,
}

/// The three calls that copy through the open storage.
#[derive(Debug, Clone, Copy)]
enum Copying {
    Export,
    Backup,
    /// The backup that reads the stored generation.
    Current,
}

impl Copying {
    /// Its first step once the keeper is set up. The generation check stands
    /// there for the joined backup, and the copy's own first step for the
    /// backup that is given its generation.
    fn step_past_the_keeper(self) -> &'static str {
        match self {
            Self::Export => "giving the notice",
            Self::Backup => "checking the backup directory",
            Self::Current => "checking the generation",
        }
    }
}

/// Make `operation`, hold it at `point` until a close has begun and the
/// storage's workers have ended, then let `loss` be recorded and, for `fails`,
/// let the step fail by itself. The call must answer as R139's order says.
async fn overtaken(operation: Copying, point: &'static str, fails: bool, loss: Loss) {
    let case = format!("{operation:?} at {point}, fails: {fails}, loss: {loss:?}");
    let Fixture {
        temp,
        data,
        workspaces,
        exclusion,
    } = Fixture::new();
    crate::sqlite::test_support::seed_backup_generation(&temp, &data, GENERATION)
        .expect("the generation is seeded");
    let storage =
        SqliteStorage::open(data.clone(), StorageOptions::default()).expect("the storage opens");
    drop(data);
    let output = temp.path().join("out/export.tar");

    let (held, reached) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel::<()>();
    let mut hold = Some(resume);
    hook_next_export(&temp.path().join("data"), move |seen| {
        if seen.at == point
            && let Some(resume) = hold.take()
        {
            held.send(()).expect("the test waits for the held call");
            resume
                .recv_timeout(TEST_WAIT)
                .map_err(std::io::Error::other)?;
            assert!(seen.closing(), "released before the close");
            match loss {
                Loss::Nothing => {}
                Loss::Latch => seen.lose_storage(),
                Loss::Memory => seen.exhaust_memory(),
            }
            if fails {
                return Err(std::io::Error::other("synthetic keeper failure"));
            }
        }
        Ok(())
    })
    .expect("the export hook is set");
    let call = std::thread::spawn({
        let (storage, output, case) = (storage.clone(), output.clone(), case.clone());
        move || {
            let backed_up = |result: std::result::Result<String, BackupRefused>| {
                let why = match loss {
                    Loss::Nothing => BackupRefusal::Stopped,
                    Loss::Latch | Loss::Memory => BackupRefusal::Unavailable,
                };
                assert_eq!(result, Err(BackupRefused { why, left: None }), "{case}");
            };
            match operation {
                Copying::Export => {
                    let why = match loss {
                        Loss::Nothing => ExportRefusal::Stopped,
                        Loss::Latch | Loss::Memory => ExportRefusal::Unavailable,
                    };
                    let result = storage.export_to(
                        owner_caller(),
                        &exclusion,
                        GENERATION,
                        &workspaces,
                        &output,
                        |_| Ok(()),
                    );
                    assert_eq!(result.map(drop), Err(refused(why)), "{case}");
                }
                Copying::Backup => {
                    backed_up(storage.backup(owner_caller(), &exclusion, GENERATION));
                }
                Copying::Current => {
                    backed_up(storage.backup_current_generation(owner_caller(), &exclusion));
                }
            }
        }
    });
    reached.recv_timeout(TEST_WAIT).expect(&case);
    let (complete, _) = close_over_a_held_call(&storage).await;
    assert!(!complete, "closed over a call: {case}");
    // With the workers gone, so is the log that a keeper would find.
    until("the storage's workers", || workers_ended(&storage)).await;

    release.send(()).expect("the held call still waits");
    call.join().expect(&case);
    assert_eq!(storage.owner.exports.pending(), None, "{case}");
    assert!(!output.exists(), "{case}");
    let backups = temp.path().join("data/backups");
    assert_eq!(
        fs::read_dir(backups)
            .expect("the backup directory is listed")
            .count(),
        0,
        "{case}"
    );
    await_test_result(&storage, "close after the call", storage.close())
        .await
        .expect("the storage closes after the call");
}

/// R139: a close that wins between two steps of an admitted call stops it, on
/// either side of the keeper setup, and the call is not reported as lost
/// storage. Storage recorded as lost, its memory ledger included, stays
/// reported as lost, also where the keeper fails by itself beside the close.
#[tokio::test]
async fn a_close_that_overtakes_an_admitted_call_stops_it_and_hides_no_loss() {
    const BEFORE_THE_COPY: [&str; 7] = [
        "admitted",
        "taking the directory",
        "checking the write-ahead log",
        "setting up the keeper",
        "opening the keeper",
        "attaching the keeper to the log",
        "keeper ready",
    ];
    for operation in [Copying::Export, Copying::Backup, Copying::Current] {
        for loss in [Loss::Nothing, Loss::Latch, Loss::Memory] {
            for point in BEFORE_THE_COPY
                .into_iter()
                .chain([operation.step_past_the_keeper()])
            {
                overtaken(operation, point, false, loss).await;
            }
            for point in ["opening the keeper", "attaching the keeper to the log"] {
                overtaken(operation, point, true, loss).await;
            }
        }
    }
}

/// The seal keeps the existing replies for calls refused before admission.
#[test]
fn a_sealed_turn_over_lost_storage_keeps_the_pre_admission_replies() {
    let f = Fixture::new();
    let storage = f.open();
    storage.failure_state().latch(
        FailureSource::Reader,
        crate::sqlite::FatalCause::SqliteCorrupt,
    );
    storage.seal_backup_export();
    let (result, _) = f.export(&storage, owner(), &f.output());
    assert_eq!(
        result.expect_err("the sealed export is refused"),
        refused(ExportRefusal::Sealed)
    );
    assert_eq!(
        storage.backup(owner_caller(), &f.exclusion, GENERATION),
        Err(BackupRefused {
            why: BackupRefusal::Sealed,
            left: None,
        })
    );
    assert!(!f.output().exists());
    assert_eq!(f.backups(), [""; 0]);
}

/// A write of one retry row, to be read back past the storage.
async fn write_retry(storage: &SqliteStorage) -> store::Result<()> {
    let caller = Caller {
        project: "p".into(),
        principal: owner(),
    };
    let work = Box::new(|unit: &mut dyn store::UnitOfWork| {
        unit.put_retry(&orch_core::store::retries::Retry {
            task: "tsk_after".into(),
            attempt: 1,
            due_at: 0,
            error: "synthetic".into(),
        })
    }) as WriteWork;
    storage.write(caller, store::Lane::Maintenance, work).await
}

fn retry_rows(data: &DataDir) -> i64 {
    open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
        .unwrap()
        .query_row("SELECT count(*) FROM retry_queue", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn live_check_damage_found_by_the_export_refuses_the_next_write() {
    let f = Fixture::new();
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    writer
        .execute(
            "INSERT INTO context_entries
                (project_id,key,value,set_by_kind,set_by_identity,ttl_ms,position,revision)
             VALUES ('p','check_canary','synthetic','owner','synthetic-owner',-1,0,1)",
            [],
        )
        .unwrap();
    drop(writer);
    let storage = f.open();
    assert_eq!(storage.failure_state().failure(), None);
    let (result, _) = f.export(&storage, owner(), &f.output());
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::Unavailable));
    let failure = storage.failure_state().failure().expect("latched");
    assert_eq!(failure.source, FailureSource::Tool);
    let denied = write_retry(&storage).await.unwrap_err();
    assert!(
        matches!(&denied, StoreError::Backend(error) if error.to_string() == "storage_unavailable"),
        "{denied:?}"
    );
    assert_eq!(retry_rows(&f.data), 0);
    assert!(!f.output().exists());
    assert_eq!(f.backups(), [""; 0]);
}

/// Damage in the copy alone, or a destination that refuses, is the export's own
/// failure: nothing latches and the next write lands.
#[tokio::test]
async fn a_copy_or_destination_failure_latches_nothing_and_writes_still_land() {
    for destination in [false, true] {
        let f = Fixture::new();
        let storage = f.open();
        let copy_damaged = std::rc::Rc::new(std::cell::Cell::new(false));
        if destination {
            LINK_FAULT.set(Some(std::io::ErrorKind::PermissionDenied));
        } else {
            let damaged = copy_damaged.clone();
            COPIED.set(Some(Box::new(move |copy| {
                copy.execute_batch(
                    "PRAGMA ignore_check_constraints=ON;
                     INSERT INTO context_entries
                        (project_id,key,value,set_by_kind,set_by_identity,ttl_ms,position,revision)
                     VALUES ('p','copy_only','synthetic','owner','synthetic-owner',-1,0,1);
                     PRAGMA ignore_check_constraints=OFF;",
                )
                .unwrap();
                damaged.set(true);
            })));
        }
        let (result, _) = f.export(&storage, owner(), &f.output());
        assert_eq!(result.unwrap_err(), refused(ExportRefusal::Failed));
        assert_eq!(copy_damaged.get(), !destination);
        assert_eq!(LINK_FAULT.take(), None);
        assert!(COPIED.take().is_none());
        assert_eq!(storage.failure_state().failure(), None);
        write_retry(&storage).await.unwrap();
        assert_eq!(retry_rows(&f.data), 1);
        assert!(!f.output().exists());
        assert_eq!(f.backups(), [""; 0]);
    }
}

#[tokio::test]
async fn m11_owner_refusal_is_repairable_and_native_latch_takes_precedence() {
    use crate::sqlite::retry_message::COPY_READ_FAULT;
    use orch_core::store::{Lane, retries::Retry};

    let f = Fixture::new();
    let storage = f.open();
    let caller = Caller {
        project: "p".into(),
        principal: owner(),
    };
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .execute(
            "INSERT INTO retry_queue VALUES ('p','tsk_synthetic',1,0,'private-marker')",
            [],
        )
        .unwrap();
    drop(writer);
    let output = f.output();
    let wrong = storage
        .export_to(
            Caller {
                project: "q".into(),
                principal: owner(),
            },
            &f.exclusion,
            GENERATION,
            &f.workspaces,
            &output,
            |_| Ok(()),
        )
        .unwrap_err();
    assert_eq!(wrong, refused(ExportRefusal::Project));
    assert_eq!(
        f.export(&storage, owner(), &output).0.unwrap_err(),
        refused(ExportRefusal::Naming {
            task: Some("tsk_synthetic".into()),
            check: "document syntax",
        })
    );
    assert!(!output.exists());
    assert!(f.backups().is_empty());
    assert!(storage.failure_state().failure().is_none());
    let save = |task: &'static str| {
        Box::new(move |unit: &mut dyn store::UnitOfWork| {
            unit.put_retry(&Retry {
                task: task.into(),
                attempt: 1,
                due_at: 0,
                error: "repaired".into(),
            })
        }) as WriteWork
    };
    storage
        .write(caller.clone(), Lane::Maintenance, save("tsk_other"))
        .await
        .unwrap();
    storage
        .write(caller.clone(), Lane::Maintenance, save("tsk_synthetic"))
        .await
        .unwrap();
    assert!(f.export(&storage, owner(), &output).0.is_ok());
    fs::remove_file(&output).unwrap();

    COPY_READ_FAULT.set(Some((false, rusqlite::ffi::SQLITE_CORRUPT_INDEX)));
    assert_eq!(
        f.export(&storage, owner(), &output).0.unwrap_err(),
        refused(ExportRefusal::Unavailable)
    );
    assert_eq!(COPY_READ_FAULT.take(), None);
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Tool
    );
    assert!(
        storage
            .write(caller, Lane::Maintenance, save("tsk_denied"))
            .await
            .is_err()
    );
    assert!(!output.exists());
    storage.close().await.unwrap();
}
