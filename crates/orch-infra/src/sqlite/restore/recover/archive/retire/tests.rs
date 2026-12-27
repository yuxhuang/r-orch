//! D-12 / IR-9: real directory operations on an invented stopped project.
use super::{MAX_ENTRIES, NamedIoError, Step, entry_error, regular_file, retire, retire_at};
use crate::data_dir::{
    RESTORE_MARKER,
    stopped::{StoppedGuard, tests::snapshot},
};
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

const SCRATCH: &str = "archive-recovery";
const RECORD: &str = "record.json";
const TEMP_RECORD: &str = "record.json.tmp-0123456789abcdef0123456789abcdef";

fn directory(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("create private fixture directory");
}

fn file(path: impl AsRef<Path>, contents: &[u8]) {
    let path = path.as_ref();
    fs::write(path, contents).expect("write invented bytes");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("set private file mode");
}

struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    scratch: PathBuf,
    project: PathBuf,
    incoming: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("create invented project root");
        let root = temp.path().join("data");
        let scratch = root.join(SCRATCH);
        let project = temp.path().join("project");
        let incoming = temp.path().join("incoming");
        for dir in [
            &root,
            &root.join("backups"),
            &root.join("restore-staging-0123456789abcdef0123456789abcdef"),
            &project,
            &incoming,
            &incoming.join("projects"),
        ] {
            directory(dir);
        }
        file(root.join("orch.lock"), b"original lock contents");
        file(root.join("orch.db"), b"invented live bytes");
        file(root.join("backups/canary"), b"retained backup");
        file(
            root.join("restore-staging-0123456789abcdef0123456789abcdef/canary"),
            b"ordinary scratch",
        );
        file(project.join(".orch-project"), b"prj_synthetic");
        file(
            incoming.join("projects/prj_synthetic.json"),
            b"invented discovery record",
        );
        file(incoming.join("source.tar"), b"invented source archive");
        Self {
            _temp: temp,
            root,
            scratch,
            project,
            incoming,
        }
    }

    fn acquire(&self) -> StoppedGuard {
        StoppedGuard::acquire(&self.root)
            .expect("hold the invented directory without writing its lock")
    }

    fn seed_input(&self) {
        let input = self.scratch.join("input");
        directory(&input);
        file(input.join("manifest.json"), b"incomplete manifest bytes");
        file(input.join("orch.db"), b"interrupted payload");
    }

    fn seed_full(&self) {
        directory(&self.scratch);
        self.seed_input();
        file(self.scratch.join(RECORD), b"opaque recovery record");
        file(self.scratch.join(TEMP_RECORD), b"opaque temporary record");
    }

    fn assert_reclaimed(&self, expected_without_scratch: &[Canary]) {
        let error = fs::symlink_metadata(&self.scratch)
            .expect_err("proven archive scratch name must be removed");
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(self.canaries(), expected_without_scratch);
    }

    fn canaries(&self) -> Vec<Canary> {
        use std::os::unix::fs::MetadataExt;
        [
            self.root.join("orch.lock"),
            self.root.join("orch.db"),
            self.root.join("backups/canary"),
            self.root
                .join("restore-staging-0123456789abcdef0123456789abcdef/canary"),
            self.project.join(".orch-project"),
            self.incoming.join("projects/prj_synthetic.json"),
            self.incoming.join("source.tar"),
        ]
        .iter()
        .map(|path| {
            let meta = fs::symlink_metadata(path).expect("canary remains");
            (
                meta.dev(),
                meta.ino(),
                meta.mode(),
                fs::read(path).expect("read canary"),
            )
        })
        .collect()
    }
}

type Canary = (u64, u64, u32, Vec<u8>);

fn stop() -> io::Error {
    io::Error::other("injected retirement fault")
}

#[test]
fn retirement_reclaims_each_proven_unmarked_prefix_in_a_fresh_lock() {
    for (scratch, input, record) in [
        (true, true, true),
        (true, true, false),
        (true, false, true),
        (true, false, false),
        (false, false, false),
    ] {
        let fixture = Fixture::new();
        let canaries = fixture.canaries();
        if scratch {
            directory(&fixture.scratch);
        }
        if input {
            fixture.seed_input();
        }
        if record {
            file(fixture.scratch.join(RECORD), b"opaque record");
        }
        let mut steps = Vec::new();

        retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
            steps.push(step);
            Ok(())
        })
        .expect("retire only proven scratch");

        assert!(
            steps.starts_with(&[Step::LookupMarker, Step::GuardSync]),
            "{steps:?}"
        );
        if record {
            let sync = steps
                .iter()
                .position(|step| *step == Step::ScratchSync)
                .expect("scratch sync");
            let remove = steps
                .iter()
                .position(|step| *step == Step::RemoveRecord)
                .expect("record unlink");
            assert!(sync < remove);
        }
        if scratch {
            assert_eq!(steps.last(), Some(&Step::ParentSync));
        }
        fixture.assert_reclaimed(&canaries);
    }
}

#[test]
fn marker_lookup_error_or_marker_object_keeps_every_entry() {
    for lookup_fails in [false, true] {
        let fixture = Fixture::new();
        fixture.seed_full();
        if !lookup_fails {
            symlink("missing-target", fixture.root.join(RESTORE_MARKER))
                .expect("invent a standing marker whose target is absent");
        }
        let before = snapshot(&fixture.root);
        let canaries = fixture.canaries();
        let mut steps = Vec::new();

        let error = retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
            steps.push(step);
            if lookup_fails && step == Step::LookupMarker {
                return Err(stop());
            }
            Ok(())
        })
        .expect_err("refuse unless marker absence is established");

        let message = error.to_string();
        let expected = if lookup_fails {
            "injected retirement fault"
        } else {
            RESTORE_MARKER
        };
        assert!(message.contains(expected), "{message}");
        assert_eq!(steps, [Step::LookupMarker]);
        assert_eq!(snapshot(&fixture.root), before);
        assert_eq!(fixture.canaries(), canaries);
    }
}

#[test]
fn failed_guard_sync_keeps_scratch_and_a_later_lock_performs_its_own_sync() {
    let fixture = Fixture::new();
    fixture.seed_full();
    let before = snapshot(&fixture.root);
    let canaries = fixture.canaries();

    let error = retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        if step == Step::GuardSync {
            return Err(stop());
        }
        Ok(())
    })
    .expect_err("guarding sync must succeed before deleting anything");

    assert!(error.to_string().contains("injected retirement fault"));
    assert_eq!(snapshot(&fixture.root), before);
    let mut synced = false;
    retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        if step == Step::GuardSync {
            synced = true;
        }
        if step == Step::ScratchSync {
            assert!(synced);
        }
        Ok(())
    })
    .expect("new lock repeats marker lookup and guarding sync");
    assert!(synced);
    fixture.assert_reclaimed(&canaries);
}

#[test]
fn failed_scratch_sync_preserves_the_record_after_removing_other_contents() {
    let fixture = Fixture::new();
    fixture.seed_full();
    let record = snapshot(&fixture.scratch.join(RECORD));
    let canaries = fixture.canaries();

    let error = retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        if step == Step::ScratchSync {
            assert!(!fixture.scratch.join("input").exists());
            assert!(!fixture.scratch.join(TEMP_RECORD).exists());
            assert_eq!(snapshot(&fixture.scratch.join(RECORD)), record);
            return Err(stop());
        }
        assert_ne!(step, Step::RemoveRecord, "record removal after failed sync");
        Ok(())
    })
    .expect_err("scratch sync failure prevents record deletion");

    assert!(error.to_string().contains("injected retirement fault"));
    assert_eq!(snapshot(&fixture.scratch.join(RECORD)), record);
    retire(&fixture.acquire()).expect("a new lock reclaims the remaining record");
    fixture.assert_reclaimed(&canaries);
}

#[test]
fn failed_final_parent_sync_reports_failure_after_scratch_name_is_gone() {
    let fixture = Fixture::new();
    fixture.seed_full();
    let canaries = fixture.canaries();

    let error = retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        if step == Step::ParentSync {
            assert!(
                !fixture.scratch.exists(),
                "parent sync follows directory removal"
            );
            return Err(stop());
        }
        Ok(())
    })
    .expect_err("directory removal is not success until the parent syncs");

    assert!(error.to_string().contains("injected retirement fault"));
    fixture.assert_reclaimed(&canaries);

    let mut synced = false;
    retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        synced |= step == Step::GuardSync;
        Ok(())
    })
    .expect("already absent scratch still needs this process's guard sync");
    assert!(synced);
}

#[test]
fn unproven_scratch_leaves_all_names_and_canaries_unchanged() {
    for (relative_name, plant) in [
        ("unrelated", 0),
        ("input/unrelated", 0),
        ("record.json.tmp-short", 0),
        ("input", 1),
        (SCRATCH, 2),
    ] {
        let fixture = Fixture::new();
        if plant == 2 {
            directory(&fixture.scratch);
            fs::set_permissions(&fixture.scratch, fs::Permissions::from_mode(0o755))
                .expect("seed unsafe scratch mode");
        } else if plant == 1 {
            directory(&fixture.scratch);
            symlink(&fixture.project, fixture.scratch.join(relative_name))
                .expect("seed a link in place of a known directory");
            file(fixture.scratch.join(RECORD), b"keep the record on refusal");
        } else {
            fixture.seed_full();
            file(
                fixture.scratch.join(relative_name),
                b"keep unrecognized entry",
            );
        }
        let before = snapshot(&fixture.root);
        let canaries = fixture.canaries();

        let error = retire(&fixture.acquire()).expect_err("refuse unproven scratch");

        let name = relative_name.rsplit('/').next().expect("case has a name");
        assert!(error.to_string().contains(name), "{error}");
        assert_eq!(snapshot(&fixture.root), before);
        assert_eq!(fixture.canaries(), canaries);
    }
}

#[test]
fn wrong_type_scratch_root_names_the_entry_and_preserves_the_tree() {
    let fixture = Fixture::new();
    file(
        &fixture.scratch,
        b"reserved name occupied by a regular file",
    );
    let before = snapshot(&fixture.root);
    let canaries = fixture.canaries();

    let error = retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        assert_eq!(step, Step::LookupMarker, "refuse before the guarding sync");
        Ok(())
    })
    .expect_err("the reserved scratch entry must be a directory");
    assert!(
        error.to_string().contains("\"archive-recovery\""),
        "{error}"
    );
    assert_named_io(error, nix::libc::ENOTDIR);
    assert_eq!(snapshot(&fixture.root), before);
    assert_eq!(fixture.canaries(), canaries);
}

#[test]
fn wrong_type_payload_leaf_names_the_entry_and_preserves_the_tree() {
    let fixture = Fixture::new();
    directory(&fixture.scratch);
    let input = fixture.scratch.join("input");
    directory(&input);
    directory(&input.join("orch.db"));
    file(
        input.join("orch.db/canary"),
        b"unexpected directory is untouched",
    );
    file(input.join("manifest.json"), b"manifest kept on refusal");
    file(fixture.scratch.join(RECORD), b"record kept on refusal");
    let before = snapshot(&fixture.root);
    let canaries = fixture.canaries();

    let error = retire_at(&fixture.acquire(), MAX_ENTRIES, &mut |step| {
        assert_eq!(step, Step::LookupMarker, "refuse before the guarding sync");
        Ok(())
    })
    .expect_err("a payload entry cannot be a directory");
    assert!(error.to_string().contains("\"orch.db\""), "{error}");
    assert_eq!(snapshot(&fixture.root), before);
    assert_eq!(fixture.canaries(), canaries);
}

#[test]
fn leaf_lookup_io_preserves_the_kind_and_original_cause() {
    let fixture = Fixture::new();
    let guard = fixture.acquire();
    let root = guard.root().expect("revalidate the invented stopped root");
    let error = regular_file(root, std::ffi::OsStr::new("record.json"))
        .expect_err("a disappeared regular leaf must refuse");
    assert!(error.to_string().contains("\"record.json\""), "{error}");
    assert_named_io(error, nix::libc::ENOENT);
}

#[test]
fn mount_refusal_escapes_the_entry_and_preserves_remediation_and_cause() {
    let name = std::ffi::OsStr::new("entry\n");
    let error = entry_error(name, io::Error::from_raw_os_error(nix::libc::EXDEV).into());
    let message = error.to_string();
    assert!(message.contains("\"entry\\n\""), "{message}");
    assert!(
        message.contains("remove the mount crossing while stopped"),
        "{message}"
    );
    assert_named_io(error, nix::libc::EXDEV);
}

fn assert_named_io(error: crate::sqlite::SqliteError, errno: i32) {
    let crate::sqlite::SqliteError::Io(error) = error else {
        panic!("expected contextual I/O error, got {error:?}");
    };
    assert_eq!(error.kind(), io::Error::from_raw_os_error(errno).kind());
    let context = error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<NamedIoError>())
        .expect("the named error retains the original I/O cause");
    assert_eq!(context.source.raw_os_error(), Some(errno));
}

#[test]
fn entry_cap_checks_the_whole_tree_before_removing_any_name() {
    assert_eq!(MAX_ENTRIES, 1_114_382);
    // Six entries in the accounting: two directories, two input files,
    // the record and its temporary sibling. Exercise one short and equality.
    for limit in [5, 6] {
        let fixture = Fixture::new();
        fixture.seed_full();
        let before = snapshot(&fixture.root);
        let canaries = fixture.canaries();
        let result = retire_at(&fixture.acquire(), limit, &mut |_| Ok(()));

        if limit == 5 {
            let error = result.expect_err("aggregate count exceeded");
            assert!(error.to_string().contains("entries"), "{error}");
            assert_eq!(snapshot(&fixture.root), before);
            assert_eq!(fixture.canaries(), canaries);
        } else {
            result.expect("aggregate count equals maximum");
            fixture.assert_reclaimed(&canaries);
        }
    }
}
