use super::*;
use crate::data_dir::spool::{FinishRecord, FinishSpool, finish_file_name};
use orch_domain::RunStatus;
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

/// An invented data directory with `blobs/tmp` and an empty spool.
fn fixture() -> (tempfile::TempDir, ConfinedDir) {
    let temp = tempfile::tempdir().expect("a temporary directory");
    orch_core::test_support::assert_hermetic(temp.path());
    let root = ConfinedDir::open(temp.path()).expect("the root");
    root.create_dir("spool")
        .expect("the spool")
        .create_dir("finish")
        .expect("the finishes");
    root.create_dir("blobs")
        .expect("the blobs")
        .create_dir("tmp")
        .expect("the temporaries");
    (temp, root)
}

fn record(run: &str) -> FinishRecord {
    FinishRecord {
        project: "p".into(),
        run: run.into(),
        lineage: "lineage".into(),
        epoch: 1,
        status: RunStatus::Failed,
        finished_at: "2026-11-28T00:00:00Z".into(),
        result: None,
        usage: None,
        last_event_number: None,
    }
}

fn place(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).expect("a synthetic entry");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("its mode");
}

/// Every name below `root` with its bytes, inode, mode and change time.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, (Vec<u8>, u64, u32, i64, i64)> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).expect("an entry");
        let bytes = if meta.is_file() {
            fs::read(&path).expect("its bytes")
        } else {
            Vec::new()
        };
        if meta.is_dir() {
            for entry in fs::read_dir(&path).expect("a directory") {
                pending.push(entry.expect("an entry").path());
            }
        }
        found.insert(
            path,
            (
                bytes,
                meta.ino(),
                meta.mode(),
                meta.ctime(),
                meta.ctime_nsec(),
            ),
        );
    }
    found
}

#[test]
fn an_absent_or_empty_spool_holds_nothing_and_none_is_made() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let root = ConfinedDir::open(temp.path()).expect("the root");
    assert_eq!(
        inventory(&root).expect("no spool"),
        SpoolInventory::default()
    );
    assert_eq!(fs::read_dir(temp.path()).expect("the root").count(), 0);
    let (temp, root) = fixture();
    let before = snapshot(temp.path());
    assert_eq!(inventory(&root).expect("empty"), SpoolInventory::default());
    assert_eq!(snapshot(temp.path()), before);
}

#[test]
fn valid_invalid_and_unreadable_entries_are_told_apart_and_all_are_left() {
    let (temp, root) = fixture();
    let finish = temp.path().join("spool/finish");
    let spool = FinishSpool::open(&root).expect("the spool");
    for run in ["run_a", "run_b"] {
        spool.write(&record(run)).expect("a held finish");
    }
    let mut checked = crate::data_dir::spool::checked::tests::record();
    checked.project = "p".into();
    checked.run = "run_checked".into();
    checked.error = Some(spool.write_error("synthetic failure").expect("its error"));
    spool.write_checked(&checked).expect("a checked finish");
    // Failed checks: a stray name, damaged bytes, a record under another
    // run's name, one over the ceiling and a missing error object.
    place(&finish.join("stray"), b"{}");
    place(&finish.join(finish_file_name("p", "damaged")), b"{}");
    let good = fs::read(finish.join(finish_file_name("p", "run_a"))).expect("a record");
    place(&finish.join(finish_file_name("p", "moved")), &good);
    let mut large = br#"{"version":2,"finish":""#.to_vec();
    large.resize(crate::data_dir::spool::MAX_FINISH_BYTES + 1, b'x');
    place(&finish.join(finish_file_name("p", "large")), &large);
    let mut lost = crate::data_dir::spool::checked::tests::record();
    lost.run = "run_lost".into();
    lost.error = Some(spool.write_error("lost failure").expect("its error"));
    spool.write_checked(&lost).expect("a checked finish");
    let object = lost.error.as_ref().expect("the reference").hash.clone();
    fs::remove_file(temp.path().join("spool/error-blobs/objects").join(object))
        .expect("the object is lost");
    // Unreadable: a link and a version that is not known.
    symlink(
        finish.join("stray"),
        finish.join(finish_file_name("p", "linked")),
    )
    .expect("a link");
    place(
        &finish.join(finish_file_name("p", "newer")),
        br#"{"version":9}"#,
    );

    let before = snapshot(temp.path());
    let found = inventory(&root).expect("a listing");
    let mut runs: Vec<_> = found.valid.iter().map(|(_, run)| run.as_str()).collect();
    runs.sort();
    assert_eq!(runs, ["run_a", "run_b", "run_checked"]);
    assert!(found.valid.iter().all(|(project, _)| project == "p"));
    assert_eq!((found.failed_check, found.unreadable), (5, 2));
    assert_eq!(snapshot(temp.path()), before);
}

#[test]
fn a_spool_that_cannot_be_listed_is_an_error_and_not_empty() {
    for name in ["spool", "spool/finish"] {
        let (temp, root) = fixture();
        fs::remove_dir_all(temp.path().join(name)).expect("removed");
        place(&temp.path().join(name), b"not a directory");
        let before = snapshot(temp.path());
        inventory(&root).expect_err(name);
        assert_eq!(snapshot(temp.path()), before);
    }
}
