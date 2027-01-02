//! Invented data only, on the reader's fixture. No process is started and no
//! database is opened.
use super::{
    super::{
        super::{Route, Step as Cleanup},
        record::{BootId, Expected, Record},
        tests::{BOOT, Import, PRIOR_BOOT, directory, file, identity, renumbered},
        writer::Step as Publication,
    },
    AT_MARKER_READ, ResumeError, Resumed, Step, resume_at, resume_held,
};
use crate::{
    data_dir::{DataDir, DataDirError, Holder, LockKind, stopped::tests::snapshot},
    sqlite::restore::marker::NAME,
};
use std::{
    cell::RefCell,
    fs, io,
    path::{Path, PathBuf},
    rc::Rc,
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
    release(&mut import);
    import
}

fn release(import: &mut Import) {
    let elsewhere = import.base.join("elsewhere");
    import.data = DataDir::acquire(&elsewhere, &holder(1)).unwrap();
}

fn temporaries(import: &Import) -> [PathBuf; 2] {
    let paths = ["1", "2"].map(|n| import.root().join(format!("{NAME}.tmp-{}", n.repeat(32))));
    for path in &paths {
        file(path, b"{", 0o600);
    }
    paths
}

/// Everything below the fixture but the lock file, which holds the holder record.
fn state(import: &Import) -> impl PartialEq + std::fmt::Debug + use<> {
    let mut entries = snapshot(&import.base);
    entries.remove(Path::new("data/orch.lock")).unwrap();
    entries
}

fn record_path(import: &Import) -> PathBuf {
    import.scratch().join("record.json")
}

fn written(import: &Import) -> Record {
    serde_json::from_slice(&fs::read(record_path(import)).unwrap()).unwrap()
}

type Outcome = Result<Option<Resumed>, ResumeError>;

fn resume_with(
    import: &Import,
    boot: io::Result<String>,
    gate: &mut dyn FnMut(Step<'_>) -> io::Result<()>,
) -> Outcome {
    resume_at(
        &import.root(),
        &holder(77),
        &import.data_home,
        &import.project,
        || BootId::from_current(boot),
        gate,
    )
}

fn resume(import: &Import) -> Outcome {
    resume_with(import, Ok(BOOT.to_owned()), &mut |_| Ok(()))
}

#[track_caller]
fn resumed(outcome: Outcome) -> Resumed {
    outcome.unwrap().expect("a standing marker")
}

#[track_caller]
fn error(outcome: Outcome) -> String {
    match outcome {
        Ok(resumed) => panic!("not refused: {resumed:?}"),
        Err(error) => error.to_string(),
    }
}

#[track_caller]
fn assert_holder(import: &Import, pid: u32) {
    let published = fs::read(import.root().join("orch.lock")).unwrap();
    assert_eq!(published, serde_json::to_vec(&holder(pid)).unwrap());
}

/// Refused with nothing changed, but for the holder record, and before any step.
#[track_caller]
fn refuses(import: &Import, boot: io::Result<String>, reason: &str) {
    temporaries(import);
    let before = state(import);
    let found = error(resume_with(import, boot, &mut |step| {
        panic!("a step after a refusal: {step:?}")
    }));
    assert!(found.contains(reason), "{reason}: {found}");
    assert_eq!(state(import), before, "{reason}");
    assert_holder(import, 77);
}

#[test]
fn a_restart_rebinds_the_record_and_hands_off_under_the_lock() {
    let mut import = stopped();
    let confirmed = import.record.clone();
    // Recorded in an earlier boot, under device numbers that have moved since.
    import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
    import.record.data_dir.identity = renumbered(&import.root());
    import.record.project_dir.identity = renumbered(&import.project);
    import.record.data_home.identity = renumbered(&import.data_home);
    import.record.projects = renumbered(&import.data_home.join("projects"));
    import.record.adoptions.insert(
        "tsk_a".into(),
        renumbered(&import.workspaces().join("tsk_a")),
    );
    import.save();
    let temporaries = temporaries(&import);
    let near = import.root().join(format!("{NAME}.tmp-{}", "g".repeat(32)));
    file(&near, b"not ours", 0o600);

    let handed = resumed(resume(&import));

    assert_eq!(handed.layout.marker, import.marker);
    assert_eq!(handed.layout.route, Route::FinalCheck);
    assert_eq!(handed.record, confirmed);
    assert_eq!(written(&import), confirmed);
    assert!(temporaries.iter().all(|path| !path.exists()));
    assert_eq!(fs::read(&near).unwrap(), b"not ours");
    assert!(import.root().join(NAME).exists());
    assert!(!import.record_entry().exists());
    assert!(!import.pointer_entry().exists());
    assert_holder(&import, 77);
    let held = DataDir::acquire(&import.root(), &holder(78)).unwrap_err();
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
    drop(handed);
    DataDir::acquire(&import.root(), &holder(78)).unwrap();
}

/// The reader's fixture and the lock that it has held since it was made, as an
/// import's first run has.
fn still_held() -> (Import, DataDir) {
    let mut import = Import::new();
    let elsewhere = import.base.join("elsewhere");
    let other = DataDir::acquire(&elsewhere, &holder(2)).expect("lock another directory");
    let held = std::mem::replace(&mut import.data, other);
    // Confirmed in this boot, so that only the boot rule's own tests move it.
    import.record.boot_id = BootId::current().expect("this boot's id");
    import.save();
    (import, held)
}

#[test]
fn a_held_lock_is_handed_on_without_a_new_holder() {
    let (import, held) = still_held();
    let published = fs::read(import.root().join("orch.lock")).expect("the holder's record");

    let handed = resumed(resume_held(held, &import.data_home, &import.project));

    assert_eq!(handed.layout.marker, import.marker);
    assert_eq!(handed.record, import.record);
    // The holder that was handed in stands: no second one was published.
    let now = fs::read(import.root().join("orch.lock")).expect("the holder's record");
    assert_eq!(now, published);
    let contender = DataDir::acquire(&import.root(), &holder(78)).expect_err("still held");
    assert!(matches!(contender, DataDirError::Held(_)), "{contender}");
}

/// A refused first run writes nothing, not even a holder record, and lets the
/// lock go.
#[test]
fn a_held_restart_refuses_before_any_change() {
    type Change = fn(&Import);
    let changes: [(Change, &str); 2] = [
        (|import| replace_lock(&import.root()), "lock inode changed"),
        (
            |import| file(&import.pointer_entry(), b"prj_other\n", 0o644),
            "the discovery entries drifted",
        ),
    ];
    for (change, reason) in changes {
        let (import, held) = still_held();
        temporaries(&import);
        change(&import);
        let before = snapshot(&import.base);

        let found = error(resume_held(held, &import.data_home, &import.project));

        assert!(found.contains(reason), "{reason}: {found}");
        assert_eq!(snapshot(&import.base), before, "{reason}");
        DataDir::acquire(&import.root(), &holder(78)).expect("the lock is let go");
    }
}

#[test]
fn a_restart_with_a_member_still_staged_hands_off_the_move() {
    let import = stopped();
    let root = import.root();
    fs::rename(
        root.join("generation"),
        root.join(super::super::tests::STAGING).join("generation"),
    )
    .unwrap();

    let handed = resumed(resume(&import));

    assert!(
        matches!(handed.layout.route, Route::MoveForward(_)),
        "{:?}",
        handed.layout.route
    );
    assert!(!root.join("generation").exists());
}

#[test]
fn a_restart_after_the_discovery_transition_keeps_the_imports_own_entries() {
    let mut import = stopped();
    import.publish();
    import.record.project_record = Expected::Staged(identity(&import.record_entry()));
    import.record.pointer = Expected::Staged(identity(&import.pointer_entry()));
    import.save();
    let discovery = import.marker.discovery().unwrap();
    import.stand(&discovery);
    let entries = snapshot(&import.data_home);

    let handed = resumed(resume(&import));

    assert_eq!(handed.layout.marker, discovery);
    assert_eq!(handed.layout.route, Route::FinalCheck);
    assert_eq!(handed.record, import.record);
    assert_eq!(snapshot(&import.data_home), entries);
}

#[test]
fn without_a_marker_the_scratch_and_the_temporaries_are_left_alone() {
    let import = stopped();
    fs::remove_file(import.root().join(NAME)).unwrap();
    temporaries(&import);
    let before = state(&import);

    let outcome = resume_at(
        &import.root(),
        &holder(77),
        &import.data_home,
        &import.project,
        || panic!("the boot id is not needed"),
        &mut |step| panic!("nothing to do: {step:?}"),
    );

    assert!(outcome.unwrap().is_none());
    assert_eq!(state(&import), before);
}

#[test]
fn the_holder_is_published_before_the_marker_is_read() {
    let import = stopped();
    file(&import.root().join(NAME), b"not a marker", 0o600);
    let lock = import.root().join("orch.lock");
    let seen = Rc::new(RefCell::new(None));
    let at_read = Rc::clone(&seen);
    AT_MARKER_READ.set(Some(Box::new(move || {
        *at_read.borrow_mut() = Some(fs::read(lock).unwrap());
    })));
    refuses(&import, Ok(BOOT.to_owned()), "refused");
    assert_eq!(
        seen.take(),
        Some(serde_json::to_vec(&holder(77)).unwrap()),
        "the holder when the marker is read"
    );
}

#[test]
fn a_contender_is_told_the_holder_and_nothing_changes() {
    let import = Import::new();
    let before = snapshot(&import.base);
    let found = resume(&import).unwrap_err();
    assert!(
        matches!(found, ResumeError::Custody(DataDirError::Held(_))),
        "{found}"
    );
    let ResumeError::Custody(DataDirError::Held(told)) = found else {
        unreachable!("asserted above");
    };
    // The fixture's holder, which keeps the lock, and not the contender.
    let standing = Holder {
        started_at: "2026-01-01T00:00:00Z".into(),
        ..holder(1)
    };
    let record = serde_json::to_string(&standing).unwrap();
    assert_eq!(told, format!("{record:?}"));
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn a_mismatch_refuses_before_any_change() {
    type Change = fn(&mut Import);
    let changes: [(Change, &str); 10] = [
        (
            |import| import.stand(&import.marker.back().unwrap()),
            "use --abandon",
        ),
        (
            |import| file(&import.root().join(NAME), br#"{"format":1}"#, 0o600),
            "not an archive import's",
        ),
        (
            |import| {
                import.record.archive_sha256 = "00".repeat(32);
                import.save();
            },
            "names another archive",
        ),
        (
            |import| fs::remove_file(record_path(import)).unwrap(),
            "the recovery record is missing",
        ),
        (
            |import| file(&import.scratch().join("input/orch.db"), b"other", 0o600),
            "retained",
        ),
        (
            |import| file(&import.root().join("orch.db"), b"other", 0o600),
            "the installed database is not the staged one",
        ),
        (
            |import| file(&import.root().join("generation"), b"other", 0o600),
            "generation",
        ),
        (
            |import| file(&import.pointer_entry(), b"prj_other\n", 0o644),
            "the discovery entries drifted",
        ),
        (
            |import| directory(&import.workspaces().join("tsk_b")),
            "the workspace adoptions are not the confirmed ones",
        ),
        (
            |import| file(&import.root().join("orch.db-wal"), b"old", 0o600),
            "unexpected placement",
        ),
    ];
    for (change, reason) in changes {
        let mut import = stopped();
        change(&mut import);
        refuses(&import, Ok(BOOT.to_owned()), reason);
    }
}

#[test]
fn only_an_earlier_boot_excuses_a_renumbered_device() {
    let mut import = stopped();
    import.record.data_home.identity = renumbered(&import.data_home);
    import.save();
    refuses(
        &import,
        Ok(BOOT.to_owned()),
        "the data home is not the recorded one",
    );
    refuses(
        &import,
        Err(io::Error::other("unreadable")),
        "current boot id",
    );
}

/// What one step does, by name. `.` is the data directory.
fn label(root: &Path, step: &Step<'_>) -> String {
    fn name(root: &Path, fd: std::os::fd::BorrowedFd<'_>) -> String {
        use std::os::unix::fs::MetadataExt;
        let stat = nix::sys::stat::fstat(fd).unwrap();
        let is = |path: &Path| {
            fs::symlink_metadata(path)
                .is_ok_and(|found| (found.dev(), found.ino()) == (stat.st_dev, stat.st_ino))
        };
        if is(root) {
            return ".".into();
        }
        let scratch = root.join("archive-recovery");
        if is(&scratch) {
            return "scratch".into();
        }
        "temporary record".into()
    }
    match step {
        Step::Cleanup(Cleanup::Sync(fd)) => format!("sync {}", name(root, *fd)),
        Step::Cleanup(Cleanup::Remove(_)) => "remove".into(),
        Step::Record(Publication::Sync(fd)) => format!("sync {}", name(root, *fd)),
        Step::Record(Publication::WriteRecord) => "write".into(),
        Step::Record(Publication::PublishRecord) => "publish".into(),
    }
}

/// The guarding sync, the sync after the cleanup, then the record's publication.
const REWRITE: [&str; 6] = [
    "sync .",
    "write",
    "sync temporary record",
    "publish",
    "sync scratch",
    "sync .",
];

fn expected_steps(temporaries: usize) -> Vec<&'static str> {
    let mut steps = vec!["sync ."];
    steps.extend(std::iter::repeat_n("remove", temporaries));
    steps.push("sync .");
    steps.extend(REWRITE);
    steps
}

#[test]
fn the_guarding_sync_comes_before_every_change_and_the_record_last() {
    for count in [0, 2] {
        let import = stopped();
        if count != 0 {
            temporaries(&import);
        }
        let root = import.root();
        let mut steps = Vec::new();
        resumed(resume_with(&import, Ok(BOOT.to_owned()), &mut |step| {
            steps.push(label(&root, &step));
            Ok(())
        }));
        assert_eq!(steps, expected_steps(count));
    }
}

#[test]
fn a_failed_step_stops_the_restart_before_anything_after_it() {
    let steps = expected_steps(2);
    let publish = steps.iter().position(|step| *step == "publish").unwrap();
    for at in 0..steps.len() {
        let mut import = stopped();
        import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
        import.save();
        let temporaries = temporaries(&import);
        let marker = fs::read(import.root().join(NAME)).unwrap();
        let old = fs::read(record_path(&import)).unwrap();
        let mut done = 0;

        let found = error(resume_with(&import, Ok(BOOT.to_owned()), &mut |_| {
            done += 1;
            if done == at + 1 {
                return Err(io::Error::other("injected"));
            }
            Ok(())
        }));

        assert!(found.contains("injected"), "{at}: {found}");
        assert_eq!(done, at + 1, "{at}");
        assert_eq!(fs::read(import.root().join(NAME)).unwrap(), marker);
        // Steps 1 and 2 are the removals.
        let left = temporaries.iter().filter(|path| path.exists()).count();
        assert_eq!(left, 3usize.saturating_sub(at.max(1)), "{at}");
        if at <= publish {
            assert_eq!(fs::read(record_path(&import)).unwrap(), old, "{at}");
        } else {
            assert_eq!(written(&import).boot_id.clone(), {
                BootId::try_from(BOOT.to_owned()).unwrap()
            });
        }

        // The next invocation finishes it.
        resumed(resume(&import));
        assert!(temporaries.iter().all(|path| !path.exists()), "{at}");
    }
}

#[test]
fn a_temporary_replaced_after_its_check_is_not_removed() {
    let import = stopped();
    let [first, second] = temporaries(&import);
    let old = fs::read(record_path(&import)).unwrap();
    let mut done = 0;

    let found = error(resume_with(&import, Ok(BOOT.to_owned()), &mut |_| {
        done += 1;
        if done == 1 {
            for path in [&first, &second] {
                fs::rename(path, path.with_extension("aside")).unwrap();
                file(path, b"newer", 0o600);
            }
        }
        Ok(())
    }));

    assert!(found.contains("temporary marker changed"), "{found}");
    assert_eq!(done, 1);
    assert_eq!(fs::read(&first).unwrap(), b"newer");
    assert_eq!(fs::read(&second).unwrap(), b"newer");
    assert_eq!(fs::read(record_path(&import)).unwrap(), old);
}

fn replace_lock(root: &Path) {
    fs::rename(root.join("orch.lock"), root.join("orch.lock.aside")).unwrap();
    file(&root.join("orch.lock"), b"", 0o600);
}

#[test]
fn a_replaced_lock_file_stops_the_restart_before_the_cleanup_and_the_record() {
    let import = stopped();
    let root = import.root();
    let temporaries = temporaries(&import);
    let old = fs::read(record_path(&import)).unwrap();
    // The boot id is read once, under the lock and before any change.
    let found = error(resume_at(
        &root,
        &holder(77),
        &import.data_home,
        &import.project,
        || {
            replace_lock(&root);
            BootId::from_current(Ok(BOOT.to_owned()))
        },
        &mut |step| panic!("a step after a refusal: {step:?}"),
    ));
    assert!(found.contains("lock inode changed"), "{found}");
    assert!(temporaries.iter().all(|path| path.exists()));
    assert_eq!(fs::read(record_path(&import)).unwrap(), old);

    let import = stopped();
    let root = import.root();
    let old = fs::read(record_path(&import)).unwrap();
    let found = error(resume_with(&import, Ok(BOOT.to_owned()), &mut |step| {
        if matches!(step, Step::Record(Publication::PublishRecord)) {
            replace_lock(&root);
        }
        Ok(())
    }));
    assert!(found.contains("lock inode changed"), "{found}");
    assert_eq!(fs::read(record_path(&import)).unwrap(), old);
}

#[test]
fn observations_that_move_after_admission_are_refused() {
    type Change = fn(&Import);
    // Each of these passes recovery's checks by itself.
    let changes: [Change; 2] = [
        |import| import.stand(&import.marker.discovery().unwrap()),
        |import| {
            let root = import.root();
            let staged = root.join(super::super::tests::STAGING);
            fs::rename(root.join("generation"), staged.join("generation")).unwrap();
        },
    ];
    for change in changes {
        let import = stopped();
        let old = fs::read(record_path(&import)).unwrap();
        let mut done = 0;

        let found = error(resume_with(&import, Ok(BOOT.to_owned()), &mut |_| {
            done += 1;
            // The sync after the cleanup, with no temporary to remove.
            if done == 2 {
                change(&import);
            }
            Ok(())
        }));

        assert!(found.contains("changed after admission"), "{found}");
        assert_eq!(done, 2);
        assert_eq!(fs::read(record_path(&import)).unwrap(), old);
    }
}
