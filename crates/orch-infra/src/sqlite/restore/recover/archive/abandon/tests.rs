//! Invented data only, on the reader's fixture in its own temporary folder. No
//! process is started and no database is opened by SQLite.
use super::{
    super::{
        binding::Selection,
        publish::{Step as Publication, publish_at},
        record::{BootId, Expected, Identity},
        resume::{ResumeError, resume_at},
        retire::retire,
        tests::{BOOT, Import, PROJECT, STAGING, digest, directory, file, identity},
        transfer::finish_members,
        writer,
    },
    abandon as abandon_and_retire, abandon_at,
};
use crate::{
    data_dir::{
        DataDir, DataDirError, Holder, LockKind,
        confined::ConfinedError,
        stopped::{Database, StoppedGuard, tests::snapshot},
    },
    sqlite::{
        SqliteError,
        migrations::SCHEMA_VERSION,
        restore::{
            abandon_restore::Step,
            marker::{Direction, Marker, NAME, archive::ArchiveDirection, archive::ArchiveMarker},
            swap::{Phase, Step as Swap},
        },
    },
};
use std::{fs, io, os::unix::fs::MetadataExt, path::Path};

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

type Canary = (u64, u64, u32, Vec<u8>);

#[track_caller]
fn canary(path: &Path) -> Canary {
    let meta = fs::symlink_metadata(path).expect("canary remains present");
    (
        meta.dev(),
        meta.ino(),
        meta.mode(),
        fs::read(path).expect("read canary bytes"),
    )
}

fn write_synthetic_retry_input(scratch_dir: &Path) {
    let input = scratch_dir.join("input");
    for dir in [
        input.clone(),
        input.join("blobs"),
        input.join("blobs/sha256"),
        input.join("repos"),
    ] {
        directory(&dir);
    }
    let mut header = vec![0; 100];
    header[..16].copy_from_slice(b"SQLite format 3\0");
    let version = u32::try_from(SCHEMA_VERSION).expect("schema version fits in u32");
    header[60..64].copy_from_slice(&version.to_be_bytes());
    file(&input.join("orch.db"), &header, 0o600);
    let manifest = serde_json::to_vec(&serde_json::json!({
        "kind": "full",
        "schema_version": SCHEMA_VERSION,
        "files": [{"name": "orch.db", "size": header.len(), "sha256": digest(&header)}],
    }))
    .expect("encode synthetic retry manifest");
    file(&input.join("manifest.json"), &manifest, 0o600);
}

#[test]
fn final_root_sync_failure_after_marker_unlink_allows_reclamation_and_safe_retry() {
    let mut import = stopped();
    let root = import.root();
    let root_identity = identity(&root);

    // Pre-existing exact discovery entries owned by this destination.
    import.publish();
    let record_entry_id = identity(&import.record_entry());
    let pointer_entry_id = identity(&import.pointer_entry());
    import.record.project_record = Expected::Present(record_entry_id);
    import.record.pointer = Expected::Present(pointer_entry_id);
    import.save();

    // Still-owned replaced live member content that abandonment puts back into `blobs/`.
    let replaced_blob =
        root.join("backups/pre-restore-20260101T000000.000000000Z/blobs/still-owned");
    file(&replaced_blob, b"still-owned live blob", 0o600);
    let live_blob = root.join("blobs/still-owned");
    let live_blob_before = canary(&replaced_blob);

    // Still-owned archive scratch in another actively locked data directory (`import.data` holds it).
    let elsewhere = import.base.join("elsewhere");
    directory(&elsewhere.join("archive-recovery"));
    directory(&elsewhere.join("archive-recovery/input"));
    file(
        &elsewhere.join("archive-recovery/input/orch.db"),
        b"other holder retained input",
        0o600,
    );
    file(
        &elsewhere.join("archive-recovery/record.json"),
        b"other holder recovery record",
        0o600,
    );
    let elsewhere_before = snapshot(&elsewhere);

    // Unrelated and still-owned canaries inside and outside the data directory.
    let retained_backup_dir = root.join("backups/20250101T000000Z-g1");
    directory(&retained_backup_dir);
    let retained_backup = retained_backup_dir.join("orch.db");
    file(&retained_backup, b"unrelated retained backup", 0o600);

    let unrelated_staging_dir = root.join("restore-staging-fedcba9876543210fedcba9876543210");
    directory(&unrelated_staging_dir);
    let unrelated_staging = unrelated_staging_dir.join("canary");
    file(&unrelated_staging, b"unrelated ordinary staging", 0o600);

    let adopted_workspace_canary = import.workspaces().join("tsk_a/canary");
    file(&adopted_workspace_canary, b"still-owned workspace", 0o600);
    let unrelated_workspace_canary = import.workspaces().join("unrelated/canary");
    file(&unrelated_workspace_canary, b"unrelated workspace", 0o600);

    let unrelated_project_record = import.data_home.join("projects/unrelated-project-record");
    file(&unrelated_project_record, b"/elsewhere\n", 0o600);

    let source_dir = import.base.join("source");
    directory(&source_dir);
    let source_archive = source_dir.join("export.tar");
    file(&source_archive, b"synthetic source archive", 0o600);

    let fixed_canary_paths = [
        import.record_entry(),
        import.pointer_entry(),
        retained_backup.clone(),
        unrelated_staging.clone(),
        adopted_workspace_canary.clone(),
        unrelated_workspace_canary.clone(),
        unrelated_project_record.clone(),
        source_archive.clone(),
    ];
    let fixed_canaries_before: Vec<Canary> =
        fixed_canary_paths.iter().map(|path| canary(path)).collect();
    let assert_canaries_intact = |stage: &str| {
        assert_eq!(canary(&live_blob), live_blob_before, "{stage}: live blob");
        let fixed_now: Vec<Canary> = fixed_canary_paths.iter().map(|path| canary(path)).collect();
        assert_eq!(fixed_now, fixed_canaries_before, "{stage}: fixed canaries");
        assert_eq!(
            snapshot(&elsewhere),
            elsewhere_before,
            "{stage}: still-owned sibling data directory"
        );
        let held = StoppedGuard::acquire(&elsewhere)
            .expect_err("still-owned sibling data directory stays locked");
        assert!(matches!(held, DataDirError::Held(_)), "{stage}: {held}");
    };

    // Inject the real final root sync failure immediately after marker unlink.
    let mut marker_removed = false;
    let mut final_sync_injected = false;
    let failed = error(abandon_with(&import, &mut |step| {
        match step {
            Step::RemoveMarker => {
                assert!(
                    root.join(NAME).exists(),
                    "standing marker must exist immediately before unlink"
                );
                marker_removed = true;
            }
            Step::Swap(Swap::Sync(fd)) if marker_removed => {
                let stat = nix::sys::stat::fstat(fd).expect("stat synced directory");
                assert_eq!(
                    Identity::of(&stat),
                    root_identity,
                    "post-unlink sync must target the data directory root"
                );
                assert!(
                    !root.join(NAME).exists(),
                    "standing marker must be absent before final root sync"
                );
                final_sync_injected = true;
                return Err(io::Error::other("injected final root sync failure"));
            }
            _ => {}
        }
        Ok(())
    }));

    assert!(marker_removed, "marker unlink step must have executed");
    assert!(
        final_sync_injected,
        "final root sync failure must have been injected after marker unlink"
    );
    assert!(
        failed.contains("may not be durable")
            && failed.contains("injected final root sync failure"),
        "unexpected final sync failure diagnostic: {failed}"
    );

    // Marker is absent, replaced state is back, and unmarked archive scratch remains on disk.
    assert_eq!(standing(&import), None);
    assert!(!root.join(NAME).exists());
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "generation"] {
        assert!(!root.join(name).exists(), "{name} should be absent");
    }
    for name in ["repos", "spool"] {
        assert_eq!(
            fs::read_dir(root.join(name))
                .expect("read restored member directory")
                .count(),
            0,
            "{name} should be empty"
        );
    }
    assert_eq!(
        fs::read_dir(root.join("blobs"))
            .expect("read restored blobs directory")
            .count(),
        1,
        "blobs should hold only the restored still-owned canary"
    );
    assert!(!root.join(STAGING).exists());
    assert!(
        !root
            .join("backups/pre-restore-20260101T000000.000000000Z")
            .exists()
    );
    assert_eq!(
        fs::read_dir(root.join("backups"))
            .expect("read backups directory")
            .count(),
        1,
        "backups should hold only the unrelated retained backup"
    );
    assert!(import.scratch().join("input/orch.db").exists());
    assert!(import.scratch().join("input/manifest.json").exists());
    assert!(import.scratch().join("record.json").exists());
    assert_canaries_intact("after injected final root sync failure");

    // Failed abandonment dropped custody; markerless recovery commands report None and keep scratch.
    assert!(
        abandon_and_retire(&root, &holder(78), &import.data_home, &import.project)
            .expect("markerless abandon")
            .is_none()
    );
    assert!(
        resume_at(
            &root,
            &holder(78),
            &import.data_home,
            &import.project,
            || BootId::from_current(Ok(BOOT.to_owned())),
            &mut |step| panic!("unexpected step on markerless resume: {step:?}"),
        )
        .expect("markerless resume")
        .is_none()
    );
    assert!(import.scratch().join("record.json").exists());

    // Without reclamation first, the existing retry scratch creation refuses AlreadyExists.
    let unreclaimed = StoppedGuard::acquire(&root)
        .expect("acquire fresh lock after failed abandonment dropped custody")
        .admit(&holder(78), Database::Optional)
        .expect("admit destination with no database");
    let blocked = writer::create_scratch(&unreclaimed)
        .expect_err("unreclaimed archive scratch must block fresh scratch creation");
    assert!(
        matches!(
            blocked,
            SqliteError::Confined(ConfinedError::Io(ref err))
                if err.kind() == io::ErrorKind::AlreadyExists
        ),
        "expected AlreadyExists before reclamation, got {blocked:?}"
    );
    assert!(import.scratch().join("record.json").exists());
    drop(unreclaimed);

    // Reacquire a fresh lock, reclaim proven unmarked scratch, then run the existing retry path.
    let guard = StoppedGuard::acquire(&root).expect("reacquire fresh lock after custody drop");
    let held = StoppedGuard::acquire(&root).expect_err("fresh lock must exclude contenders");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");

    retire(&guard).expect("reclaim proven unmarked archive scratch under fresh lock");
    let scratch_err = fs::symlink_metadata(import.scratch())
        .expect_err("reclamation must remove unmarked archive-recovery directory");
    assert_eq!(scratch_err.kind(), io::ErrorKind::NotFound);
    assert_canaries_intact("after reclamation");

    let retry_data = guard
        .admit(&holder(79), Database::Optional)
        .expect("admit fresh lock for archive retry");
    let _retry_scratch = writer::create_scratch(&retry_data)
        .expect("create fresh archive recovery scratch after reclamation");
    write_synthetic_retry_input(&import.scratch());

    let retry_digest = "bc".repeat(32);
    let task_ids = vec!["tsk_a".to_owned(), "tsk_b".to_owned()];
    let mut seen_adoptions = Vec::new();
    let confirmed = writer::confirm(
        &Selection {
            data: &retry_data,
            data_home: &import.data_home,
            project_dir: &import.project,
        },
        &writer::Import {
            project_id: PROJECT,
            archive_sha256: &retry_digest,
            task_ids: &task_ids,
        },
        |adopted| {
            seen_adoptions.extend(adopted.iter().map(|name| (*name).to_owned()));
            Ok(())
        },
    )
    .expect("confirm fresh archive retry after reclamation");

    assert_eq!(seen_adoptions, ["tsk_a"]);
    assert_eq!(confirmed.project_id, PROJECT);
    assert_eq!(confirmed.archive_sha256, retry_digest);
    assert_eq!(confirmed.data_dir.identity, root_identity);
    assert_eq!(confirmed.project_record, Expected::Present(record_entry_id));
    assert_eq!(confirmed.pointer, Expected::Present(pointer_entry_id));
    assert_eq!(
        confirmed.adoptions.get("tsk_a").copied(),
        Some(identity(&import.workspaces().join("tsk_a")))
    );
    assert!(import.scratch().join("record.json").exists());
    assert!(import.scratch().join("input/orch.db").exists());

    // The newly confirmed retry scratch stays protected while `retry_data` holds custody.
    let retry_scratch_before = snapshot(&import.scratch());
    let retry_held = StoppedGuard::acquire(&root)
        .expect_err("fresh retry must keep exclusive custody until dropped");
    assert!(matches!(retry_held, DataDirError::Held(_)), "{retry_held}");
    assert_eq!(snapshot(&import.scratch()), retry_scratch_before);

    drop(retry_data);
    drop(StoppedGuard::acquire(&root).expect("custody released cleanly after retry drop"));
    assert_canaries_intact("after safe retry");
}
