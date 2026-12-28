//! Invented data only, on the reader's fixture in its own temporary folder. No
//! process is started and no database is opened by SQLite.
use super::{
    super::{
        publish::{Step as Publication, publish_at},
        record::BootId,
        resume::{ResumeError, resume_at},
        tests::{BOOT, Import, STAGING, file},
        transfer::finish_members,
    },
    abandon_at,
};
use crate::{
    data_dir::{DataDir, DataDirError, Holder, LockKind, stopped::tests::snapshot},
    sqlite::restore::{
        abandon_restore::Step,
        marker::{Direction, Marker, NAME, archive::ArchiveDirection, archive::ArchiveMarker},
        swap::{Phase, Step as Swap},
    },
};
use std::{fs, io, path::Path};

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

type Outcome = Result<Option<DataDir>, ResumeError>;

fn abandon_with(import: &Import, gate: &mut dyn FnMut(Step<'_>) -> io::Result<()>) -> Outcome {
    abandon_at(
        &import.root(),
        &holder(77),
        &import.data_home,
        &import.project,
        || BootId::from_current(Ok(BOOT.to_owned())),
        gate,
    )
}

fn abandon(import: &Import) -> Outcome {
    abandon_with(import, &mut |_| Ok(()))
}

#[track_caller]
fn error(outcome: Outcome) -> String {
    match outcome {
        Ok(done) => panic!("not refused: {done:?}"),
        Err(error) => error.to_string(),
    }
}

fn standing(import: &Import) -> Option<ArchiveMarker> {
    fs::read(import.root().join(NAME))
        .ok()
        .map(|bytes| ArchiveMarker::decode(&bytes).expect("a readable marker"))
}

/// The two places that discovery names live in.
fn discovery(import: &Import) -> impl PartialEq + std::fmt::Debug + use<> {
    (snapshot(&import.data_home), snapshot(&import.project))
}

/// The destination had no database: its empty directories are back, and nothing
/// of the import stands at a live name.
#[track_caller]
fn assert_abandoned(import: &Import) {
    let root = import.root();
    assert_eq!(standing(import), None);
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "generation"] {
        assert!(!root.join(name).exists(), "{name}");
    }
    for name in ["blobs", "repos", "spool"] {
        assert_eq!(
            fs::read_dir(root.join(name))
                .expect("read a member directory")
                .count(),
            0,
            "{name}"
        );
    }
    assert!(!root.join(STAGING).exists());
    assert_eq!(
        fs::read_dir(root.join("backups"))
            .expect("read the backups")
            .count(),
        0
    );
    // Retiring the scratch is the next action, not this one.
    assert!(import.scratch().join("input/orch.db").exists());
    assert!(import.scratch().join("record.json").exists());
}

#[test]
fn the_destination_is_put_back_under_the_same_lock_and_discovery_is_left_as_found() {
    let import = stopped();
    // Entries that are not this import's: abandonment alone passes them over.
    file(&import.pointer_entry(), b"prj_other\n", 0o644);
    file(&import.record_entry(), b"/elsewhere\n", 0o600);
    let found = discovery(&import);

    let data = abandon(&import)
        .expect("abandon the import")
        .expect("a standing marker");

    assert_abandoned(&import);
    assert_eq!(discovery(&import), found);
    let held = DataDir::acquire(&import.root(), &holder(78)).expect_err("a refusal");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
    drop(data);
    DataDir::acquire(&import.root(), &holder(78)).expect("acquire the data directory");
}

#[test]
fn a_transfer_that_stopped_part_way_is_put_back() {
    let import = stopped();
    let root = import.root();
    fs::rename(
        root.join("generation"),
        root.join(STAGING).join("generation"),
    )
    .expect("move a member back");

    abandon(&import)
        .expect("abandon the import")
        .expect("a standing marker");

    assert_abandoned(&import);
}

fn name(step: &Step<'_>) -> &'static str {
    match step {
        Step::Cleanup(_) => "cleanup",
        Step::Swap(Swap::WriteMarker) => "write marker",
        Step::Swap(Swap::PublishMarker) => "publish marker",
        Step::Swap(Swap::Move(Phase::In, _)) => "unstage",
        Step::Swap(Swap::Move(Phase::Out, _)) => "put back",
        Step::Swap(Swap::Sync(_)) => "sync",
        Step::EmptyStaging => "empty staging",
        Step::RemoveStaging => "remove staging",
        Step::RemoveReplaced => "remove replaced",
        Step::RemoveMarker => "remove marker",
    }
}

fn recorded_steps() -> Vec<&'static str> {
    let import = stopped();
    let mut seen = Vec::new();
    abandon_with(&import, &mut |step| {
        seen.push(name(&step));
        Ok(())
    })
    .expect("abandon the import");
    seen
}

#[test]
fn back_is_published_before_the_first_move_and_the_marker_is_removed_last() {
    let changes: Vec<_> = recorded_steps()
        .into_iter()
        .filter(|step| !matches!(*step, "sync" | "cleanup"))
        .collect();
    let mut expected = vec!["write marker", "publish marker"];
    expected.extend(["unstage"; 5]);
    expected.extend(["put back"; 3]);
    expected.extend([
        "empty staging",
        "remove staging",
        "remove replaced",
        "remove marker",
    ]);
    assert_eq!(changes, expected);
}

#[test]
fn a_stop_at_every_step_is_finished_by_another_abandonment() {
    let steps = recorded_steps();
    let publish = steps
        .iter()
        .position(|s| *s == "publish marker")
        .expect("the back publication");
    for at in 0..steps.len() {
        let import = stopped();
        let found = discovery(&import);
        let mut done = 0;

        let failed = error(abandon_with(&import, &mut |_| {
            done += 1;
            if done == at + 1 {
                return Err(io::Error::other("injected"));
            }
            Ok(())
        }));

        assert!(failed.contains("injected"), "{at}: {failed}");
        assert_eq!(done, at + 1, "{at}");
        // Only the last sync comes after the marker is gone.
        if at + 1 == steps.len() {
            assert!(failed.contains("may not be durable"), "{failed}");
            assert!(abandon(&import).expect("find no marker").is_none());
        } else {
            let direction = standing(&import).expect("a standing marker").direction();
            let turned = if at <= publish {
                ArchiveDirection::Forward
            } else {
                ArchiveDirection::Back
            };
            assert_eq!(direction, turned, "{at}: {}", steps[at]);
            if turned == ArchiveDirection::Back {
                let refused = resume_at(
                    &import.root(),
                    &holder(77),
                    &import.data_home,
                    &import.project,
                    || BootId::from_current(Ok(BOOT.to_owned())),
                    &mut |step| panic!("a step after a refusal: {step:?}"),
                )
                .expect_err("a refusal")
                .to_string();
                assert!(refused.contains("use --abandon"), "{at}: {refused}");
            }
            abandon(&import)
                .expect("abandon the import")
                .expect("a standing marker");
        }
        assert_abandoned(&import);
        assert_eq!(discovery(&import), found, "{at}");
    }
}

/// A publication stopped at `stop`, by a continuation that released the lock.
fn published_until(mut stop: impl FnMut(&Publication<'_>) -> bool) -> Import {
    let import = stopped();
    let resumed = resume_at(
        &import.root(),
        &holder(77),
        &import.data_home,
        &import.project,
        || BootId::from_current(Ok(BOOT.to_owned())),
        &mut |_| Ok(()),
    )
    .expect("restart the import")
    .expect("a standing marker");
    let resumed =
        finish_members(resumed, &import.data_home, &import.project).expect("finish the members");
    publish_at(resumed, &import.data_home, &import.project, &mut |step| {
        if stop(&step) {
            return Err(io::Error::other("injected"));
        }
        Ok(())
    })
    .expect_err("a refusal");
    import
}

#[test]
fn a_publication_stopped_before_its_marker_turned_may_be_abandoned() {
    let import = published_until(|step| matches!(step, Publication::Marker(Swap::PublishMarker)));
    let temporaries = |import: &Import| {
        fs::read_dir(import.root())
            .expect("list the data directory")
            .map(|entry| {
                entry
                    .expect("a directory entry")
                    .file_name()
                    .into_string()
                    .expect("a UTF-8 name")
            })
            .filter(|name| name.starts_with("restore-in-progress.tmp-"))
            .count()
    };
    assert_eq!(temporaries(&import), 1);

    abandon(&import)
        .expect("abandon the import")
        .expect("a standing marker");

    assert_eq!(temporaries(&import), 0);
    assert_abandoned(&import);
}

#[test]
fn a_visible_discovery_marker_bars_abandonment_even_before_its_sync() {
    let mut renamed = false;
    // Stops at the first sync after the rename.
    let import = published_until(|step| {
        if renamed && matches!(step, Publication::Marker(Swap::Sync(_))) {
            return true;
        }
        renamed |= matches!(step, Publication::Marker(Swap::PublishMarker));
        false
    });
    let before = state(&import);

    let refused = error(abandon_with(&import, &mut |step| {
        panic!("a step after a refusal: {step:?}")
    }));

    assert!(refused.contains("use --continue"), "{refused}");
    assert_eq!(state(&import), before);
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
fn what_is_not_verified_is_refused_before_any_change() {
    type Change = fn(&mut Import);
    let changes: [(Change, &str); 8] = [
        (
            |import| file(&import.root().join(NAME), &plain(), 0o600),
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
            |import| {
                fs::remove_file(import.scratch().join("record.json")).expect("remove the record")
            },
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
            |import| fs::remove_dir(import.workspaces().join("tsk_a")).expect("remove a workspace"),
            "the workspace adoptions are not the confirmed ones",
        ),
        (
            |import| file(&import.root().join("orch.db-wal"), b"old", 0o600),
            "unexpected placement",
        ),
        (
            |import| {
                fs::remove_dir(import.root().join(STAGING)).expect("remove the staging directory")
            },
            "use --continue",
        ),
    ];
    for (change, reason) in changes {
        let mut import = stopped();
        change(&mut import);
        let before = state(&import);

        let refused = error(abandon_with(&import, &mut |step| {
            panic!("a step after a refusal: {step:?}")
        }));

        assert!(refused.contains(reason), "{reason}: {refused}");
        assert_eq!(state(&import), before, "{reason}");
    }
}

/// A whole plain restore's marker.
fn plain() -> Vec<u8> {
    Marker {
        format: 1,
        staging: "0123456789abcdef".repeat(2),
        replaced_at: "20260101T000000.000000000Z".into(),
        backup: "synthetic".into(),
        manifest_sha256: "ab".repeat(32),
        destination_sha256: "12".repeat(32),
        lineage: "cd".repeat(16),
        generation: "Ab_-0".repeat(4) + "z",
        confirmation: crate::sqlite::restore::marker::Confirmation::Typed,
        direction: Direction::Forward,
        database_sha256: "ef".repeat(32),
        replaced: [false; 7],
        staged: [true, false, false, true, true, true, true],
    }
    .encode()
    .expect("encode the marker")
}

#[test]
fn the_retained_input_is_verified_again_before_anything_is_removed() {
    let import = stopped();

    let refused = error(abandon_with(&import, &mut |step| {
        if matches!(step, Step::Swap(Swap::Move(Phase::Out, _))) {
            file(&import.scratch().join("input/orch.db"), b"other", 0o600);
        }
        Ok(())
    }));

    assert!(refused.contains("retained"), "{refused}");
    assert!(import.root().join(STAGING).join("orch.db").exists());
    assert_eq!(
        standing(&import).expect("a standing marker").direction(),
        ArchiveDirection::Back
    );
}

#[test]
fn without_a_marker_nothing_but_the_holder_is_written() {
    let import = stopped();
    fs::remove_file(import.root().join(NAME)).expect("remove the marker");
    let before = state(&import);

    let done = abandon_at(
        &import.root(),
        &holder(77),
        &import.data_home,
        &import.project,
        || panic!("the boot id is not needed"),
        &mut |step| panic!("nothing to do: {step:?}"),
    )
    .expect("find no marker");

    assert!(done.is_none());
    assert_eq!(state(&import), before);
}

#[test]
fn a_contender_is_told_the_holder_and_nothing_changes() {
    let import = Import::new();
    let before = snapshot(&import.base);

    let refused = abandon(&import).expect_err("a refusal");

    assert!(
        matches!(refused, ResumeError::Custody(DataDirError::Held(_))),
        "{refused}"
    );
    assert_eq!(snapshot(&import.base), before);
}
