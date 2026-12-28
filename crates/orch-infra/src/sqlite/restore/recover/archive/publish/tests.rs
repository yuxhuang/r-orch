//! Invented data only, on the reader's fixture in its own temporary folder. No
//! process is started and no database is opened by SQLite.
use super::{
    super::{
        record::{BootId, Expected},
        resume::{Resumed, resume_at},
        tests::{BOOT, Import, PRIOR_BOOT, STAGING, directory, file, identity, place},
        transfer::finish_members,
        writer::Step as Publication,
    },
    Entry, Step, publish_at,
};
use crate::{
    data_dir::{
        DataDir, DataDirError, Holder, LockKind,
        stopped::{StoppedGuard, tests::snapshot},
    },
    sqlite::restore::{
        marker::{NAME, archive::ArchiveDirection, archive::ArchiveMarker},
        swap::Step as Swap,
    },
};
use std::{
    fs, io,
    os::{
        fd::BorrowedFd,
        unix::fs::{MetadataExt, PermissionsExt},
    },
    path::Path,
};

fn holder(pid: u32) -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid,
        started_at: "2026-01-02T00:00:00Z".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}

/// The reader's fixture with its lock released, as a stopped process leaves it.
fn stopped() -> Import {
    let mut import = Import::new();
    let elsewhere = import.base.join("elsewhere");
    import.data = DataDir::acquire(&elsewhere, &holder(1)).expect("acquire the data directory");
    import
}

/// A project directory that is the parent of the project record too.
fn shared_parent() -> Import {
    let mut import = stopped();
    let projects = import.data_home.join("projects");
    import.project = projects.clone();
    import.record.project_dir = place(&projects);
    import.record.adoptions.clear();
    import.save();
    import
}

/// The lock, the recovery checks and the member moves of one `--continue`.
fn restart(import: &Import, boot: &str) -> Option<Resumed> {
    let resumed = resume_at(
        &import.root(),
        &holder(77),
        &import.data_home,
        &import.project,
        || BootId::from_current(Ok(boot.to_owned())),
        &mut |_| Ok(()),
    )
    .expect("restart the import")?;
    Some(finish_members(resumed, &import.data_home, &import.project).expect("finish the members"))
}

fn publish(
    import: &Import,
    resumed: Resumed,
    gate: &mut dyn FnMut(Step<'_>) -> io::Result<()>,
) -> Result<DataDir, String> {
    publish_at(resumed, &import.data_home, &import.project, gate).map_err(|e| e.to_string())
}

fn run(
    import: &Import,
    gate: &mut dyn FnMut(Step<'_>) -> io::Result<()>,
) -> Result<DataDir, String> {
    publish(
        import,
        restart(import, BOOT).expect("a standing marker"),
        gate,
    )
}

fn standing(import: &Import) -> Option<ArchiveMarker> {
    fs::read(import.root().join(NAME))
        .ok()
        .map(|bytes| ArchiveMarker::decode(&bytes).expect("a readable marker"))
}

fn assert_entry(path: &Path, bytes: &str, mode: u32) {
    let stat = fs::symlink_metadata(path).expect("stat the entry");
    assert!(stat.is_file(), "{path:?}");
    assert_eq!(stat.permissions().mode() & 0o7777, mode, "{path:?}");
    assert_eq!(stat.nlink(), 1, "{path:?}");
    assert_eq!(
        fs::read_to_string(path).expect("read the entry"),
        bytes,
        "{path:?}"
    );
}

#[track_caller]
fn assert_published(import: &Import) {
    assert_entry(
        &import.record_entry(),
        &format!("{}\n", import.root().to_str().expect("a UTF-8 path")),
        0o600,
    );
    assert_entry(&import.pointer_entry(), "prj_test1\n", 0o644);
    let root = import.root();
    assert_eq!(standing(import), None);
    assert!(!root.join(STAGING).exists());
    for name in ["orch.db", "generation", "blobs", "repos", "spool"] {
        assert!(root.join(name).exists(), "{name}");
    }
    // Retiring the scratch is the next action, not this one.
    assert!(import.scratch().join("input/orch.db").exists());
    assert!(import.scratch().join("record.json").exists());
}

#[test]
fn both_entries_are_published_and_the_marker_removed_under_the_same_lock() {
    let import = stopped();

    let data = run(&import, &mut |step| {
        let held = StoppedGuard::acquire(&import.root()).expect_err("discovery holds the lock");
        assert!(matches!(held, DataDirError::Held(_)), "{step:?}: {held}");
        Ok(())
    })
    .expect("publish discovery");

    assert_published(&import);
    let held = DataDir::acquire(&import.root(), &holder(78)).expect_err("a refusal");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
    drop(data);
    DataDir::acquire(&import.root(), &holder(78)).expect("acquire the data directory");
}

/// What a sync's descriptor is. The record's parent is named first, so a shared
/// parent reads as `projects`.
fn synced(import: &Import, fd: BorrowedFd<'_>) -> &'static str {
    let stat = nix::sys::stat::fstat(fd).expect("stat the descriptor");
    let is = |path: &Path| {
        fs::symlink_metadata(path)
            .is_ok_and(|found| (found.dev(), found.ino()) == (stat.st_dev, stat.st_ino))
    };
    [
        (import.root(), "data"),
        (import.data_home.join("projects"), "projects"),
        (import.project.clone(), "project"),
        (import.record_entry(), "record file"),
        (import.pointer_entry(), "pointer file"),
        (import.scratch(), "scratch"),
    ]
    .into_iter()
    .find_map(|(path, name)| is(&path).then_some(name))
    .unwrap_or("temporary")
}

fn label(import: &Import, step: &Step<'_>) -> String {
    match step {
        Step::Marker(Swap::Sync(fd)) | Step::Record(Publication::Sync(fd)) | Step::Sync(fd) => {
            format!("sync {}", synced(import, *fd))
        }
        Step::Marker(Swap::WriteMarker) => "write marker".into(),
        Step::Marker(Swap::PublishMarker) => "publish marker".into(),
        Step::Marker(Swap::Move(..)) => "move".into(),
        Step::Record(Publication::WriteRecord) => "write binding".into(),
        Step::Record(Publication::PublishRecord) => "publish binding".into(),
        Step::Stage(Entry::ProjectRecord) => "stage record".into(),
        Step::Stage(Entry::Pointer) => "stage pointer".into(),
        Step::Link(Entry::ProjectRecord) => "link record".into(),
        Step::Link(Entry::Pointer) => "link pointer".into(),
        Step::RemoveStaging => "remove staging".into(),
        Step::RemoveMarker => "remove marker".into(),
    }
}

/// The rewrite of the recovery record that binds one staged file.
const BIND: [&str; 6] = [
    "sync data",
    "write binding",
    "sync temporary",
    "publish binding",
    "sync scratch",
    "sync data",
];

/// Every step of one publication. A shared parent reads as `projects` both times.
fn steps(shared: bool) -> Vec<&'static str> {
    let final_project = if shared {
        "sync projects"
    } else {
        "sync project"
    };
    let mut steps = vec![
        "write marker",
        "sync temporary",
        "publish marker",
        "sync data",
        "stage record",
    ];
    steps.extend(BIND);
    steps.extend(["link record", "sync projects", "stage pointer"]);
    steps.extend(BIND);
    steps.extend([
        "link pointer",
        "sync record file",
        "sync pointer file",
        "sync projects",
        final_project,
        "remove staging",
        "sync data",
        "remove marker",
        "sync data",
    ]);
    steps
}

#[test]
fn the_record_and_its_parent_sync_come_before_the_pointer_and_both_parents_are_synced_last() {
    for (shared, import) in [(false, stopped()), (true, shared_parent())] {
        let mut seen = Vec::new();
        run(&import, &mut |step| {
            seen.push(label(&import, &step));
            Ok(())
        })
        .expect("publish discovery");
        assert_eq!(seen, steps(shared), "shared: {shared}");
    }
}

#[test]
fn a_failed_record_parent_sync_leaves_no_pointer() {
    for import in [stopped(), shared_parent()] {
        let mut linked = false;
        let error = run(&import, &mut |step| {
            // The record's parent, not whichever sync happens to come next.
            if linked && label(&import, &step) == "sync projects" {
                return Err(io::Error::other("injected"));
            }
            linked |= matches!(step, Step::Link(Entry::ProjectRecord));
            Ok(())
        })
        .expect_err("a refusal");

        assert!(error.contains("injected"), "{error}");
        assert!(import.record_entry().exists());
        assert!(!import.pointer_entry().exists());
        assert_eq!(
            standing(&import).expect("a standing marker").direction(),
            ArchiveDirection::Discovery
        );
        run(&import, &mut |_| Ok(())).expect("publish discovery");
        assert_published(&import);
    }
}

// One test for each layout: they share nothing, and the walks are long.
#[test]
fn a_stop_at_every_step_is_finished_by_another_continuation() {
    stop_at_every_step(false, stopped);
}

#[test]
fn a_stop_at_every_step_with_one_shared_parent_is_finished_too() {
    stop_at_every_step(true, shared_parent);
}

fn stop_at_every_step(shared: bool, make: fn() -> Import) {
    let count = steps(shared).len();
    for at in 0..count {
        let import = make();
        let mut done = 0;
        let error = run(&import, &mut |_| {
            done += 1;
            if done == at + 1 {
                return Err(io::Error::other("injected"));
            }
            Ok(())
        })
        .expect_err("a refusal");
        assert!(error.contains("injected"), "{at}: {error}");
        assert_eq!(done, at + 1, "{at}");

        let record = import.record_entry().exists();
        let pointer = import.pointer_entry().exists();
        assert!(record || !pointer, "{at}: a pointer without its record");
        if !import.root().join(STAGING).exists() {
            assert!(record && pointer, "{at}: staging gone too early");
        }
        let kept: Vec<_> = [import.record_entry(), import.pointer_entry()]
            .into_iter()
            .filter(|path| path.exists())
            .map(|path| (identity(&path), path))
            .collect();

        // Only the last sync comes after the marker is gone.
        if at + 1 == count {
            assert!(error.contains("run the command again"), "{error}");
            assert_eq!(standing(&import), None);
            assert!(restart(&import, BOOT).is_none());
        } else {
            let direction = standing(&import).expect("a standing marker").direction();
            // The marker turns at its publication, before any entry.
            let turned = if at < 3 {
                ArchiveDirection::Forward
            } else {
                ArchiveDirection::Discovery
            };
            assert_eq!(direction, turned, "{at}");
            run(&import, &mut |_| Ok(())).expect("publish discovery");
        }
        assert_published(&import);
        for (was, path) in kept {
            assert_eq!(identity(&path), was, "{at}: {path:?} was written again");
        }
    }
}

#[test]
fn a_boot_change_drops_an_unpublished_binding_and_stages_anew() {
    let import = stopped();
    run(&import, &mut |step| {
        if matches!(step, Step::Link(Entry::ProjectRecord)) {
            return Err(io::Error::other("injected"));
        }
        Ok(())
    })
    .expect_err("a refusal");
    assert!(!import.record_entry().exists());

    let resumed = restart(&import, PRIOR_BOOT).expect("restart the import");
    assert_eq!(resumed.record.project_record, Expected::Absent);
    publish(&import, resumed, &mut |_| Ok(())).expect("publish discovery");

    assert_published(&import);
}

#[test]
fn an_exact_entry_that_preflight_found_is_kept_and_nothing_is_staged_for_it() {
    let mut import = stopped();
    import.publish();
    import.record.project_record = Expected::Present(identity(&import.record_entry()));
    import.record.pointer = Expected::Present(identity(&import.pointer_entry()));
    import.save();
    let before = [import.record_entry(), import.pointer_entry()].map(|path| identity(&path));

    let mut seen = Vec::new();
    run(&import, &mut |step| {
        seen.push(label(&import, &step));
        Ok(())
    })
    .expect("publish discovery");

    assert!(
        !seen
            .iter()
            .any(|step| step.starts_with("stage") || step.starts_with("link")),
        "{seen:?}"
    );
    assert_published(&import);
    assert_eq!(
        [import.record_entry(), import.pointer_entry()].map(|path| identity(&path)),
        before
    );
}

/// What stands after a publication that was refused under the discovery marker.
#[track_caller]
fn assert_stopped(import: &Import) {
    assert_eq!(
        standing(import).expect("a standing marker").direction(),
        ArchiveDirection::Discovery
    );
    assert!(import.root().join(STAGING).is_dir());
}

#[test]
fn an_entry_that_appears_before_the_link_is_left_as_it_is() {
    let mapping = |import: &Import| format!("{}\n", import.root().to_str().expect("a UTF-8 path"));
    // Foreign bytes, and this import's bytes in a file it did not stage.
    for matching in [false, true] {
        for entry in [Entry::ProjectRecord, Entry::Pointer] {
            let import = stopped();
            let (path, bytes, mode) = match entry {
                Entry::ProjectRecord => (import.record_entry(), mapping(&import), 0o600),
                Entry::Pointer => (import.pointer_entry(), "prj_test1\n".into(), 0o644),
            };
            let bytes = if matching { bytes } else { "other\n".into() };
            let error = run(&import, &mut |step| {
                if matches!(step, Step::Link(at) if at == entry) {
                    file(&path, bytes.as_bytes(), mode);
                }
                Ok(())
            })
            .expect_err("a refusal");

            assert!(error.contains("appeared"), "{entry:?}: {error}");
            assert_eq!(fs::read_to_string(&path).expect("read the entry"), bytes);
            assert_stopped(&import);
            if entry == Entry::ProjectRecord {
                assert!(!import.pointer_entry().exists());
            }
        }
    }
}

#[test]
fn a_matching_record_of_another_writer_gets_no_pointer() {
    let import = stopped();
    let mapping = format!("{}\n", import.root().to_str().expect("a UTF-8 path"));
    let error = run(&import, &mut |step| {
        if matches!(step, Step::Marker(Swap::PublishMarker)) {
            file(&import.record_entry(), mapping.as_bytes(), 0o600);
        }
        Ok(())
    })
    .expect_err("a refusal");

    assert!(error.contains("project record"), "{error}");
    assert!(!import.pointer_entry().exists());
    assert_stopped(&import);
}

#[test]
fn a_parent_that_is_replaced_before_the_link_receives_nothing() {
    for (entry, parent) in [
        (Entry::ProjectRecord, "home/projects"),
        (Entry::Pointer, "project"),
    ] {
        let import = stopped();
        let parent = import.base.join(parent);
        let aside = import.base.join("aside");
        let error = run(&import, &mut |step| {
            if matches!(step, Step::Link(at) if at == entry) {
                fs::rename(&parent, &aside).expect("move the parent aside");
                directory(&parent);
            }
            Ok(())
        })
        .expect_err("a refusal");

        assert!(error.contains("is not the recorded one"), "{error}");
        assert_eq!(
            fs::read_dir(&parent).expect("read the replacement").count(),
            0,
            "{entry:?}"
        );
        assert_stopped(&import);
    }
}

/// Everything below the fixture but the lock file, which holds the holder record.
fn state(import: &Import) -> impl PartialEq + std::fmt::Debug + use<> {
    let mut entries = snapshot(&import.base);
    entries
        .remove(Path::new("data/orch.lock"))
        .expect("the lock file is listed");
    entries
}

#[test]
fn a_drift_after_the_restart_is_refused_before_the_marker_turns() {
    type Change = fn(&mut Import, &mut Resumed);
    let changes: [(Change, &str); 4] = [
        (
            |_, resumed| resumed.record.task_ids.push("tsk_c".into()),
            "changed after restart",
        ),
        (
            |import, _| file(&import.scratch().join("input/orch.db"), b"other", 0o600),
            "retained",
        ),
        (
            |import, _| file(&import.pointer_entry(), b"prj_other\n", 0o644),
            "the discovery entries drifted",
        ),
        (
            |import, _| {
                let lock = import.root().join("orch.lock");
                fs::rename(&lock, import.root().join("orch.lock.aside"))
                    .expect("move the lock aside");
                file(&lock, b"", 0o600);
            },
            "lock inode changed",
        ),
    ];
    for (change, reason) in changes {
        let mut import = stopped();
        let mut resumed = restart(&import, BOOT).expect("restart the import");
        change(&mut import, &mut resumed);
        let before = state(&import);

        let error = publish(&import, resumed, &mut |step| {
            panic!("a step after a refusal: {step:?}")
        })
        .expect_err("a refusal");

        assert!(error.contains(reason), "{reason}: {error}");
        assert_eq!(state(&import), before, "{reason}");
    }
}

#[test]
fn members_that_are_still_to_be_moved_are_refused() {
    let import = stopped();
    let root = import.root();
    fs::rename(
        root.join("generation"),
        root.join(STAGING).join("generation"),
    )
    .expect("move a member back");
    let resumed = resume_at(
        &root,
        &holder(77),
        &import.data_home,
        &import.project,
        || BootId::from_current(Ok(BOOT.to_owned())),
        &mut |_| Ok(()),
    )
    .expect("restart the import")
    .expect("a standing marker");
    let before = state(&import);

    let error = publish(&import, resumed, &mut |step| {
        panic!("a step after a refusal: {step:?}")
    })
    .expect_err("a refusal");

    assert!(error.contains("still to be moved"), "{error}");
    assert_eq!(state(&import), before);
}
