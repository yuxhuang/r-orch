//! Invented data only. The sweep opens no database, so most cases lay their
//! leftovers out by hand; the first ones let staging and the swap make them.
use super::super::{
    marker::Confirmation,
    swap::{Record, Step as SwapStep, swap_at},
    sweep::{Step, Swept, open_backups, sweep, sweep_at},
};
use super::*;
use crate::data_dir::{RESTORE_MARKER as MARKER, stopped::tests::snapshot};

const STAGED: [&str; 2] = [
    "restore-staging-0123456789abcdef0123456789abcdef",
    "restore-staging-fedcba9876543210fedcba9876543210",
];
const TEMPORARY: [&str; 2] = [
    "restore-in-progress.tmp-0123456789abcdef0123456789abcdef",
    "restore-in-progress.tmp-fedcba9876543210fedcba9876543210",
];
const REPLACED: [&str; 2] = [
    "pre-restore-20260101T000000.000000000Z",
    "pre-restore-20260101T000000.000000001Z",
];
const BOTH: Swept = Swept {
    staging: 2,
    temporaries: 2,
    pre_restore: 2,
};

fn hex(digit: &str, length: usize) -> String {
    digit.repeat(length)
}

fn directories(paths: &[PathBuf]) {
    for path in paths {
        fs::create_dir_all(path).unwrap();
        fs::set_permissions(path, PermissionsExt::from_mode(0o700)).unwrap();
    }
}

fn file(path: PathBuf, bytes: &str) {
    fs::write(&path, bytes).unwrap();
    fs::set_permissions(path, PermissionsExt::from_mode(0o600)).unwrap();
}

/// A data directory that holds a live state and what a completed restore and a
/// backup keep, none of which a sweep may touch.
struct Lived {
    temp: tempfile::TempDir,
    data: DataDir,
}

impl Lived {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = acquire(&temp.path().join("data"));
        let lived = Self { temp, data };
        let root = lived.root();
        let completed = root.join("backups/pre-restore-20250101T000000.000000000Z");
        directories(&[completed.clone(), root.join("backups/20250101T000000Z-g1")]);
        file(completed.join("orch.db"), "replaced by a completed restore");
        file(root.join("backups/20250101T000000Z-g1/orch.db"), "a backup");
        file(root.join("orch.db"), "live");
        file(root.join("generation"), "live generation");
        file(root.join("spool/finish/held"), "live finish");
        lived
    }

    fn root(&self) -> PathBuf {
        self.data.database_path().parent().unwrap().to_owned()
    }

    /// Two of each leftover. One staging directory holds a tree with a symbolic
    /// link out of the data directory and a second name of a live file.
    fn leave(&self) {
        let root = self.root();
        let outside = self.temp.path().join("outside");
        directories(std::slice::from_ref(&outside));
        file(outside.join("canary"), "outside");
        let tree = root.join(STAGED[0]);
        directories(&[
            tree.join("blobs/sha256/ab"),
            tree.join("upgrade"),
            root.join(STAGED[1]),
            root.join("backups").join(REPLACED[0]),
            root.join("backups").join(REPLACED[1]),
        ]);
        file(tree.join("orch.db"), "staged");
        file(tree.join("blobs/sha256/ab/object"), "staged object");
        symlink(&outside, tree.join("blobs/out")).unwrap();
        fs::hard_link(root.join("generation"), tree.join("upgrade/second-name")).unwrap();
        file(root.join(TEMPORARY[0]), "half a marker");
        file(root.join(TEMPORARY[1]), "");
    }

    fn assert_outside_is_whole(&self) {
        assert_eq!(
            fs::read(self.temp.path().join("outside/canary")).unwrap(),
            b"outside"
        );
    }
}

#[test]
fn ordinary_sweep_leaves_archive_recovery_even_when_it_removes_restore_staging() {
    let fixture = Lived::new();
    let root = fixture.root();
    let archive = root.join("archive-recovery");
    directories(&[archive.join("input"), root.join(STAGED[0])]);
    file(archive.join("input/orch.db"), "invented extracted bytes");
    file(archive.join("record.json"), "invented recovery record");
    let before = snapshot(&archive);

    assert_eq!(
        sweep(&fixture.data).expect("sweep unmarked restore staging"),
        Swept {
            staging: 1,
            ..Swept::default()
        }
    );
    assert!(!root.join(STAGED[0]).exists());
    assert_eq!(snapshot(&archive), before);
}

/// R138's two rows before the marker: whatever staging and the swap leave when
/// they stop there, one sweep gives back the data directory they started from.
#[tokio::test]
async fn a_stop_before_the_marker_leaves_only_scratch_that_one_sweep_removes() {
    for database_only in [false, true] {
        let fixture = if database_only {
            Fixture::database_only().await
        } else {
            Fixture::new().await
        };
        let before = tree(&fixture.root());
        let staged = |count| Swept {
            staging: 1,
            temporaries: 0,
            pre_restore: count,
        };
        for stop in [
            Point::Verified,
            Point::Stamped,
            Point::Hashed,
            Point::ReadBack,
            Point::Written,
        ] {
            fixture
                .run_with(|_| {}, STAGED[0], &mut |point, _| {
                    if point == stop {
                        Err(io::Error::other("synthetic stop"))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();
            assert_eq!(sweep(&fixture.data).unwrap(), staged(0), "{stop:?}");
            assert_eq!(tree(&fixture.root()), before, "{stop:?}");
        }

        // Production's own names: the staging, the replaced-state directory
        // and, when the swap stops before the publication, the temporary marker.
        for stop_publication in [None, Some(false), Some(true)] {
            let backup = ConfinedDir::open(&fixture.backup).unwrap();
            let files: Vec<_> = fixture
                .files
                .iter()
                .map(|(name, size, sha256)| Entry {
                    name,
                    size: *size,
                    sha256,
                })
                .collect();
            let pre = Preconditions {
                backup: &backup,
                kind: fixture.kind,
                schema_version: fixture.schema as u32,
                files: &files,
                task_ids_and_workspaces_checked: true,
                no_recorded_process_alive: true,
                confirmed: true,
                space_checked: true,
                generations: Generations {
                    replaced_file: 0,
                    replaced_database: 0,
                    backup: 0,
                },
                project_directory: None,
            };
            let made = stage(&fixture.data, &pre, NOW).unwrap();
            let mut temporaries = 0;
            if let Some(after_write) = stop_publication {
                let manifest = measure(&fixture.backup.join("manifest.json")).1;
                let record = Record {
                    backup: "synthetic-backup",
                    manifest_sha256: &manifest,
                    destination_sha256: &"12".repeat(32),
                    confirmation: Confirmation::Typed,
                };
                swap_at(&fixture.data, &pre, &record, &made, &mut |step| {
                    let stop = match step {
                        SwapStep::WriteMarker => !after_write,
                        SwapStep::PublishMarker => after_write,
                        _ => false,
                    };
                    if stop {
                        Err(io::Error::other("synthetic stop"))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();
                temporaries = usize::from(after_write);
            }
            let expected = Swept {
                temporaries,
                ..staged(1)
            };
            assert_eq!(sweep(&fixture.data).unwrap(), expected);
            assert_eq!(tree(&fixture.root()), before, "{stop_publication:?}");
        }
    }
}

/// Each step as `<what> <name>`, a sync as the directory it syncs.
fn traced(lived: &Lived, failing: Option<usize>) -> (Result<Swept>, Vec<String>) {
    let inode = |path: PathBuf| fs::metadata(path).unwrap().ino();
    let root = inode(lived.root());
    let backups = inode(lived.root().join("backups"));
    let mut trace = Vec::new();
    let result = sweep_at(&lived.data, &mut |step| {
        trace.push(match step {
            Step::OpenBackups => "open backups".into(),
            Step::Empty(name) => format!("empty {}", name.to_str().unwrap()),
            Step::Remove(name) => format!("remove {}", name.to_str().unwrap()),
            Step::Sync(fd) => match nix::sys::stat::fstat(fd)?.st_ino {
                ino if ino == root => "sync root".into(),
                ino if ino == backups => "sync backups".into(),
                _ => "sync another".into(),
            },
        });
        if failing == Some(trace.len() - 1) {
            return Err(io::Error::other("synthetic stop"));
        }
        Ok(())
    });
    (result, trace)
}

#[test]
fn each_removal_is_followed_by_the_sync_of_the_directory_that_held_it() {
    let lived = Lived::new();
    lived.leave();
    let (result, trace) = traced(&lived, None);
    assert_eq!(result.unwrap(), BOTH);
    let expected = [
        "open backups".into(),
        format!("remove {}", TEMPORARY[0]),
        format!("remove {}", TEMPORARY[1]),
        format!("empty {}", STAGED[0]),
        format!("remove {}", STAGED[0]),
        format!("empty {}", STAGED[1]),
        format!("remove {}", STAGED[1]),
        "sync root".into(),
        format!("remove {}", REPLACED[0]),
        format!("remove {}", REPLACED[1]),
        "sync backups".into(),
    ];
    assert_eq!(trace, expected);

    // An earlier sweep may have removed and not synced, so a sweep that finds
    // nothing syncs all the same.
    let before = snapshot(&lived.root());
    let (result, trace) = traced(&lived, None);
    assert_eq!(result.unwrap(), Swept::default());
    assert_eq!(trace, ["open backups", "sync root", "sync backups"]);
    assert_eq!(snapshot(&lived.root()), before);
}

#[test]
fn a_sweep_stopped_at_any_removal_or_sync_is_finished_by_the_next() {
    let whole = Lived::new();
    whole.leave();
    let steps = traced(&whole, None).1.len();
    // One open, six names, two of them emptied first, and two syncs.
    assert_eq!(steps, 11);
    for failing in 0..steps {
        let lived = Lived::new();
        let expected = tree(&lived.root());
        lived.leave();
        let (result, trace) = traced(&lived, Some(failing));
        let error = result.unwrap_err().to_string();
        assert!(error.contains("synthetic stop"), "{failing}: {error}");
        assert_eq!(trace.len(), failing + 1, "it went on: {trace:?}");
        // What a sweep may not touch is there after the stop, too.
        let stopped = tree(&lived.root());
        for (path, held) in &expected {
            assert_eq!(stopped.get(path), Some(held), "{failing}: {path:?}");
        }
        lived.assert_outside_is_whole();
        sweep(&lived.data).unwrap();
        assert_eq!(tree(&lived.root()), expected, "{failing}");
        lived.assert_outside_is_whole();
    }
}

#[test]
fn an_emptying_that_fails_part_way_is_finished_by_the_next_sweep() {
    let lived = Lived::new();
    let expected = tree(&lived.root());
    let staging = lived.root().join(STAGED[0]);
    let closed = staging.join("b");
    directories(std::slice::from_ref(&closed));
    file(staging.join("a"), "a");
    file(staging.join("c"), "c");
    fs::set_permissions(&closed, PermissionsExt::from_mode(0o000)).unwrap();
    let result = sweep(&lived.data);
    // For the temporary directory, whatever the sweep did.
    fs::set_permissions(&closed, PermissionsExt::from_mode(0o700)).unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Permission denied")
    );
    assert!(staging.join("a").exists(), "it went on past the failure");
    assert!(!staging.join("c").exists(), "nothing was removed first");
    assert_eq!(
        sweep(&lived.data).unwrap(),
        Swept {
            staging: 1,
            ..Swept::default()
        }
    );
    assert_eq!(tree(&lived.root()), expected);
}

#[test]
fn only_what_a_restore_makes_is_removed() {
    let lived = Lived::new();
    let root = lived.root();
    let backups = root.join("backups");
    let outside = lived.temp.path().join("outside");
    directories(&[outside.clone(), outside.join("empty")]);
    file(outside.join("canary"), "outside");

    // Names that no restore gives, each as the kind of entry it would be.
    for name in [
        "restore-staging-".to_owned(),
        "restore-staging-synthetic".to_owned(),
        format!("restore-staging-{}", hex("a", 31)),
        format!("restore-staging-{}", hex("a", 33)),
        format!("restore-staging-{}", hex("A", 32)),
        format!("restore-staging-{}", hex("g", 32)),
        format!("{}.kept", STAGED[0]),
        format!("x{}", STAGED[0]),
        // The right name in the wrong directory.
        REPLACED[0].to_owned(),
        format!("backups/{}", STAGED[0]),
        "backups/pre-restore-".to_owned(),
        "backups/pre-restore-20260101T000000Z".to_owned(),
        "backups/pre-restore-synthetic".to_owned(),
        format!("backups/{}.kept", REPLACED[0]),
        "backups/pre-migration-v1-1".to_owned(),
    ] {
        directories(&[root.join(name)]);
    }
    for name in [
        "restore-in-progress.tmp".to_owned(),
        "restore-in-progress.tmp-".to_owned(),
        format!("restore-in-progress.tmp-{}", hex("a", 31)),
        format!("restore-in-progress.tmp-{}", hex("a", 33)),
        format!("restore-in-progress.tmp-{}", hex("A", 32)),
        format!("{}.kept", TEMPORARY[0]),
        format!("{MARKER}.old"),
        format!("backups/{}", TEMPORARY[0]),
    ] {
        file(root.join(name), "unrelated");
    }

    // The names a restore gives, on entries it does not make.
    let named = |start: &str, digit: &str| root.join(format!("{start}{}", hex(digit, 32)));
    file(named("restore-staging-", "1"), "a file");
    symlink(&outside, named("restore-staging-", "2")).unwrap();
    symlink("absent", named("restore-staging-", "3")).unwrap();
    directories(&[named("restore-in-progress.tmp-", "4")]);
    symlink(
        outside.join("canary"),
        named("restore-in-progress.tmp-", "5"),
    )
    .unwrap();
    fs::hard_link(
        root.join("generation"),
        named("restore-in-progress.tmp-", "6"),
    )
    .unwrap();
    file(backups.join(REPLACED[0]), "a file");
    symlink(outside.join("empty"), backups.join(REPLACED[1])).unwrap();
    // A replaced state that is not empty, beside the completed restore's.
    let kept = backups.join("pre-restore-20260101T000000.000000002Z");
    directories(&[kept.join("spool")]);

    let before = (snapshot(&root), snapshot(&outside));
    assert_eq!(sweep(&lived.data).unwrap(), Swept::default());
    assert_eq!((snapshot(&root), snapshot(&outside)), before);
}

/// A marker that fails its check is still a marker (R138).
#[test]
fn nothing_is_swept_while_anything_has_the_markers_name() {
    type Stand = (&'static str, fn(&Path));
    let stands: [Stand; 4] = [
        ("bytes", |marker| file(marker.to_owned(), "{}")),
        ("empty", |marker| file(marker.to_owned(), "")),
        ("directory", |marker| directories(&[marker.to_owned()])),
        ("dangling link", |marker| symlink("absent", marker).unwrap()),
    ];
    for (name, stand) in stands {
        let lived = Lived::new();
        lived.leave();
        stand(&lived.root().join(MARKER));
        let before = snapshot(&lived.root());
        let error = sweep(&lived.data).unwrap_err().to_string();
        assert!(error.contains("unfinished restore"), "{name}: {error}");
        assert_eq!(snapshot(&lived.root()), before, "{name}");
    }
}

#[test]
fn an_unusable_backups_entry_refuses_before_anything_is_removed() {
    // Only a name that nothing has counts as no `backups`.
    for entry in ["link", "dangling link", "file"] {
        let lived = Lived::new();
        lived.leave();
        let backups = lived.root().join("backups");
        let aside = lived.temp.path().join("aside");
        fs::rename(&backups, &aside).unwrap();
        match entry {
            "link" => symlink(&aside, &backups).unwrap(),
            "dangling link" => symlink("absent", &backups).unwrap(),
            _ => file(backups, "not a directory"),
        }
        let before = (snapshot(&lived.root()), snapshot(&aside));
        sweep(&lived.data).unwrap_err();
        assert_eq!(
            (snapshot(&lived.root()), snapshot(&aside)),
            before,
            "{entry}"
        );
    }
}

/// The data directory's lock does not cover what a file system mounted at
/// `backups/` holds. No mount is made here: the sweep's own open is shown one
/// that Linux already has, only to be refused by it, and that refusal is then
/// raised at the open's place in a sweep.
#[test]
fn a_mount_at_backups_refuses_before_anything_is_removed() {
    let device = |path: &str| fs::metadata(path).unwrap().dev();
    assert_ne!(device("/"), device("/dev"), "/dev is no mount here");
    let top = ConfinedDir::open(Path::new("/")).unwrap();
    let refused = open_backups(&top, "dev", &mut |_| Ok(()));
    assert!(
        matches!(&refused, Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(nix::libc::EXDEV)),
        "{refused:?}"
    );

    // The leftovers below `backups/` stand for what the mounted system holds.
    let lived = Lived::new();
    lived.leave();
    let outside = lived.temp.path().join("outside");
    let before = (snapshot(&lived.root()), snapshot(&outside));
    let mut steps = 0;
    sweep_at(&lived.data, &mut |step| {
        steps += 1;
        match step {
            Step::OpenBackups => Err(io::Error::from_raw_os_error(nix::libc::EXDEV)),
            _ => Ok(()),
        }
    })
    .unwrap_err();
    assert_eq!(steps, 1);
    assert_eq!((snapshot(&lived.root()), snapshot(&outside)), before);
}

/// The unlink takes the file that was looked at: one that has its name by then
/// is kept and not counted. The look and the unlink are two steps, so this is
/// no guard against a writer that works at the same time.
#[test]
fn a_temporary_file_replaced_before_its_removal_is_kept() {
    let lived = Lived::new();
    let root = lived.root();
    let temporary = root.join(TEMPORARY[0]);
    file(temporary.clone(), "half a marker");
    let swept = sweep_at(&lived.data, &mut |step| {
        if matches!(step, Step::Remove(_)) {
            fs::remove_file(&temporary)?;
            fs::hard_link(root.join("generation"), &temporary)?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(swept, Swept::default());
    assert_eq!(fs::read(&temporary).unwrap(), b"live generation");
}

/// A stopped command may be admitted to a layout that lacks `backups/`.
#[test]
fn a_data_directory_without_backups_is_swept() {
    let lived = Lived::new();
    fs::remove_dir_all(lived.root().join("backups")).unwrap();
    directories(&[lived.root().join(STAGED[0])]);
    assert_eq!(
        sweep(&lived.data).unwrap(),
        Swept {
            staging: 1,
            ..Swept::default()
        }
    );
    assert!(!lived.root().join(STAGED[0]).exists());
    assert!(!lived.root().join("backups").exists());
}
