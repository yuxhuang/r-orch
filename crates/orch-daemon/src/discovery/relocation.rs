//! Whether a project directory other than the recorded one is a move or a copy
//! (spec R34). The inactive start helper records an adopted path in SQLite.

use orch_core::store::{Caller, StoreError};
use orch_infra::data_dir::confined::{self, ConfinedDir, ConfinedError, FileAccess};
use orch_infra::data_dir::paths::validate_project_id;
use orch_infra::sqlite::SqliteStorage;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

/// What the caller found at `.orch-project` in the recorded directory, read as
/// spec R107 says.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RecordedPointer {
    /// The lookup reported that there is no such entry.
    Absent,
    /// A valid pointer holding a project ID.
    Project(String),
    /// The open, the check of the opened file or the read failed, or the entry
    /// is not a valid pointer (`InvalidData`). Never to be reported as `Absent`.
    Indeterminate(io::ErrorKind),
}

/// Observe the pointer relative to the already-confined recorded directory.
pub(crate) fn observe_recorded_pointer(recorded: &ConfinedDir) -> RecordedPointer {
    recorded_pointer(recorded.open_file_if_present(".orch-project", FileAccess::Untrusted))
}

/// Only an open that found no entry is `Absent`. An error is never absence,
/// whatever its kind.
fn recorded_pointer(opened: confined::Result<Option<File>>) -> RecordedPointer {
    match opened {
        Ok(Some(file)) => read_recorded_pointer(file),
        Ok(None) => RecordedPointer::Absent,
        Err(ConfinedError::Io(error)) => RecordedPointer::Indeterminate(error.kind()),
        Err(_) => RecordedPointer::Indeterminate(io::ErrorKind::InvalidData),
    }
}

fn read_recorded_pointer(file: impl Read) -> RecordedPointer {
    let mut bytes = Vec::new();
    // Inspect one byte past the maximum so an oversized file cannot look valid.
    if let Err(error) = file.take(65).read_to_end(&mut bytes) {
        return RecordedPointer::Indeterminate(error.kind());
    }
    let id = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.strip_suffix('\n'))
        .filter(|id| validate_project_id(id).is_ok());
    match id {
        Some(id) => RecordedPointer::Project(id.into()),
        None => RecordedPointer::Indeterminate(io::ErrorKind::InvalidData),
    }
}

/// A start that may go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Relocation {
    /// The project directory is the recorded one.
    Unchanged,
    /// The recorded directory no longer holds the project: the new path is to be
    /// recorded.
    Moved,
}

/// A start that must be refused.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum RelocationRefused {
    #[error(
        "Refusing project `{}`: it is a copy, because `{}` still holds the same project id. \
         Nothing was changed.",
        shown(.current),
        shown(.recorded)
    )]
    Copied { recorded: PathBuf, current: PathBuf },
    #[error(
        "Refusing project `{}`: cannot tell whether it was moved or copied, because \
         `.orch-project` in `{}` could not be checked ({kind}). Nothing was changed.",
        shown(.current),
        shown(.recorded)
    )]
    Indeterminate {
        recorded: PathBuf,
        current: PathBuf,
        kind: io::ErrorKind,
    },
}

fn shown(path: &Path) -> String {
    orch_proto::path::escape_controls(&path.to_string_lossy())
}

/// Decide what the project directory `current` is to the database that records
/// `recorded`. Both paths are canonical. `pointer` is what `recorded` holds; it
/// is not consulted when the two paths are equal.
pub(crate) fn classify_relocation(
    project: &str,
    recorded: &Path,
    current: &Path,
    pointer: RecordedPointer,
) -> Result<Relocation, RelocationRefused> {
    if recorded == current {
        return Ok(Relocation::Unchanged);
    }
    let (recorded, current) = (recorded.to_path_buf(), current.to_path_buf());
    match pointer {
        RecordedPointer::Absent => Ok(Relocation::Moved),
        RecordedPointer::Project(held) if held != project => Ok(Relocation::Moved),
        RecordedPointer::Project(_) => Err(RelocationRefused::Copied { recorded, current }),
        RecordedPointer::Indeterminate(kind) => Err(RelocationRefused::Indeterminate {
            recorded,
            current,
            kind,
        }),
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum RecordRelocationError {
    #[error(transparent)]
    Refused(#[from] RelocationRefused),
    #[error(transparent)]
    Storage(#[from] StoreError),
}

/// The caller holds the project and data ownership locks and has verified the
/// current canonical directory and its pointer for `caller.project`.
pub(crate) async fn record_relocation(
    storage: &SqliteStorage,
    caller: Caller,
    current: &Path,
) -> Result<Relocation, RecordRelocationError> {
    record_relocation_with(storage, caller, current, |dir, name| {
        dir.open_dir_if_present(name)
    })
    .await
}

async fn record_relocation_with(
    storage: &SqliteStorage,
    caller: Caller,
    current: &Path,
    open_dir: impl Fn(&ConfinedDir, &OsStr) -> confined::Result<Option<ConfinedDir>>,
) -> Result<Relocation, RecordRelocationError> {
    let (recorded, revision) = storage.recorded_project_directory(caller.clone()).await?;
    if recorded == current {
        return Ok(Relocation::Unchanged);
    }
    let pointer = observe_at_recorded_path(&recorded, open_dir);
    let decision = classify_relocation(&caller.project, &recorded, current, pointer)?;
    if decision == Relocation::Moved {
        storage
            .record_project_move(caller, &recorded, revision, current)
            .await?;
    }
    Ok(decision)
}

fn observe_at_recorded_path(
    path: &Path,
    open_dir: impl Fn(&ConfinedDir, &OsStr) -> confined::Result<Option<ConfinedDir>>,
) -> RecordedPointer {
    let open = || {
        let mut parts = path.components();
        if parts.next() != Some(Component::RootDir) {
            return Err(ConfinedError::InvalidName(path.as_os_str().to_owned()));
        }
        // Walk from a held root without following a replacement symlink in
        // any component of the previously canonical path.
        let mut dir = ConfinedDir::open(Path::new("/"))?;
        for part in parts {
            let Some(child) = open_dir(&dir, part.as_os_str())? else {
                return Ok(None);
            };
            dir = child;
        }
        Ok(Some(dir))
    };
    match open() {
        Ok(Some(dir)) => observe_recorded_pointer(&dir),
        Ok(None) => RecordedPointer::Absent,
        Err(ConfinedError::Io(error)) => RecordedPointer::Indeterminate(error.kind()),
        Err(_) => RecordedPointer::Indeterminate(io::ErrorKind::InvalidData),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::Principal;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::StorageOptions;
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::sync::Arc;

    const RECORDED: &str = "/synthetic/recorded";
    const CURRENT: &str = "/synthetic/current";

    struct InitFixture {
        _root: tempfile::TempDir,
        data: Arc<DataDir>,
        recorded: PathBuf,
        current: PathBuf,
        caller: Caller,
    }

    impl InitFixture {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let canonical = root.path().canonicalize().unwrap();
            let recorded = canonical.join("recorded");
            let current = canonical.join("current");
            fs::create_dir(&recorded).unwrap();
            fs::write(recorded.join(".orch-project"), b"prj_one\n").unwrap();
            let caller = Caller {
                project: "prj_one".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            };
            let data = DataDir::acquire(
                &canonical.join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap();
            SqliteStorage::seed_relocation_fixture(&data, &caller.project, &recorded).unwrap();
            Self {
                _root: root,
                data: Arc::new(data),
                recorded,
                current,
                caller,
            }
        }

        fn open(&self) -> SqliteStorage {
            SqliteStorage::open(self.data.clone(), StorageOptions::default()).unwrap()
        }

        async fn assert_record(&self, storage: &SqliteStorage, path: &Path, revision: i64) {
            let stored = storage
                .recorded_project_directory(self.caller.clone())
                .await
                .unwrap();
            assert_eq!(stored, (path.to_path_buf(), revision));
        }
    }

    #[tokio::test]
    async fn a_confirmed_move_survives_reopen_and_is_recorded_once() {
        let f = InitFixture::new();
        let storage = f.open();
        f.assert_record(&storage, &f.recorded, 1).await;
        fs::rename(&f.recorded, &f.current).unwrap();
        assert_eq!(
            record_relocation(&storage, f.caller.clone(), &f.current)
                .await
                .unwrap(),
            Relocation::Moved
        );
        f.assert_record(&storage, &f.current, 2).await;
        storage.close().await.unwrap();
        let reopened = f.open();
        assert_eq!(
            record_relocation(&reopened, f.caller.clone(), &f.current)
                .await
                .unwrap(),
            Relocation::Unchanged
        );
        f.assert_record(&reopened, &f.current, 2).await;
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn directory_metadata_not_found_refuses_and_preserves_the_init_record() {
        let f = InitFixture::new();
        let storage = f.open();
        f.assert_record(&storage, &f.recorded, 1).await;
        fs::create_dir(&f.current).unwrap();
        fs::write(f.current.join(".orch-project"), b"prj_one\n").unwrap();
        let error = record_relocation_with(&storage, f.caller.clone(), &f.current, |dir, name| {
            let child = dir.open_dir_if_present(name)?;
            if name == f.recorded.file_name().unwrap() {
                assert!(child.is_some());
                // Model the error the confined opener returns after a successful name open.
                return Err(io::Error::from(io::ErrorKind::NotFound).into());
            }
            Ok(child)
        })
        .await
        .unwrap_err();
        let expected = RelocationRefused::Indeterminate {
            recorded: f.recorded.clone(),
            current: f.current.clone(),
            kind: io::ErrorKind::NotFound,
        };
        assert!(matches!(error, RecordRelocationError::Refused(actual) if actual == expected));
        f.assert_record(&storage, &f.recorded, 1).await;
        storage.close().await.unwrap();
        let reopened = f.open();
        f.assert_record(&reopened, &f.recorded, 1).await;
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn copy_and_indeterminate_refusals_preserve_the_init_record() {
        for copy in [true, false] {
            let f = InitFixture::new();
            let storage = f.open();
            f.assert_record(&storage, &f.recorded, 1).await;
            fs::create_dir(&f.current).unwrap();
            fs::write(f.current.join(".orch-project"), b"prj_one\n").unwrap();
            if !copy {
                fs::write(f.recorded.join(".orch-project"), b"malformed pointer\n").unwrap();
            }
            let error = record_relocation(&storage, f.caller.clone(), &f.current)
                .await
                .unwrap_err();
            let expected = if copy {
                RelocationRefused::Copied {
                    recorded: f.recorded.clone(),
                    current: f.current.clone(),
                }
            } else {
                RelocationRefused::Indeterminate {
                    recorded: f.recorded.clone(),
                    current: f.current.clone(),
                    kind: io::ErrorKind::InvalidData,
                }
            };
            assert!(matches!(error, RecordRelocationError::Refused(actual) if actual == expected));
            f.assert_record(&storage, &f.recorded, 1).await;
            storage.close().await.unwrap();
            let reopened = f.open();
            f.assert_record(&reopened, &f.recorded, 1).await;
            reopened.close().await.unwrap();
        }
    }

    #[test]
    fn a_missing_recorded_directory_and_a_linked_ancestor_are_distinct() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let target = root.join("target");
        let linked = root.join("linked");
        fs::create_dir(&target).unwrap();
        symlink(&target, &linked).unwrap();
        let open_dir = |dir: &ConfinedDir, name: &OsStr| dir.open_dir_if_present(name);
        assert_eq!(
            observe_at_recorded_path(&root.join("absent"), open_dir),
            RecordedPointer::Absent
        );
        assert!(matches!(
            observe_at_recorded_path(&linked.join("absent"), open_dir),
            RecordedPointer::Indeterminate(_)
        ));
    }

    fn classify(pointer: RecordedPointer) -> Result<Relocation, RelocationRefused> {
        classify_relocation("prj_one", Path::new(RECORDED), Path::new(CURRENT), pointer)
    }

    #[test]
    fn the_recorded_directory_is_unchanged_whatever_was_observed() {
        for pointer in [
            RecordedPointer::Absent,
            RecordedPointer::Project("prj_one".into()),
            RecordedPointer::Project("prj_two".into()),
            RecordedPointer::Indeterminate(io::ErrorKind::PermissionDenied),
        ] {
            let same =
                classify_relocation("prj_one", Path::new(RECORDED), Path::new(RECORDED), pointer);
            assert_eq!(same, Ok(Relocation::Unchanged));
        }
    }

    #[test]
    fn a_recorded_directory_without_a_pointer_is_a_move() {
        assert_eq!(classify(RecordedPointer::Absent), Ok(Relocation::Moved));
    }

    #[test]
    fn a_recorded_directory_holding_another_project_is_a_move() {
        for other in ["prj_two", "prj_one2", "prj_on", "PRJ_ONE"] {
            assert_eq!(
                classify(RecordedPointer::Project(other.into())),
                Ok(Relocation::Moved),
                "{other}"
            );
        }
    }

    #[test]
    fn a_recorded_directory_still_holding_the_project_is_a_copy_naming_both_paths() {
        let refused = classify(RecordedPointer::Project("prj_one".into())).unwrap_err();
        assert_eq!(
            refused,
            RelocationRefused::Copied {
                recorded: RECORDED.into(),
                current: CURRENT.into(),
            }
        );
        assert_eq!(
            refused.to_string(),
            "Refusing project `/synthetic/current`: it is a copy, because \
             `/synthetic/recorded` still holds the same project id. Nothing was changed."
        );
    }

    #[test]
    fn an_indeterminate_pointer_is_refused_naming_both_paths() {
        for kind in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::InvalidData,
            io::ErrorKind::NotFound,
            io::ErrorKind::Other,
        ] {
            let refused = classify(RecordedPointer::Indeterminate(kind)).unwrap_err();
            assert_eq!(
                refused,
                RelocationRefused::Indeterminate {
                    recorded: RECORDED.into(),
                    current: CURRENT.into(),
                    kind,
                }
            );
            assert_eq!(
                refused.to_string(),
                format!(
                    "Refusing project `/synthetic/current`: cannot tell whether it was moved or \
                     copied, because `.orch-project` in `/synthetic/recorded` could not be \
                     checked ({kind}). Nothing was changed."
                )
            );
        }
    }

    #[test]
    fn a_refusal_prints_control_characters_escaped() {
        let recorded = Path::new("/synthetic/re\ncorded");
        let current = Path::new("/synthetic/cur\u{1b}rent");
        for pointer in [
            RecordedPointer::Project("prj_one".into()),
            RecordedPointer::Indeterminate(io::ErrorKind::Other),
        ] {
            let shown = classify_relocation("prj_one", recorded, current, pointer)
                .unwrap_err()
                .to_string();
            assert!(!shown.chars().any(char::is_control), "{shown:?}");
            for path in [recorded, current] {
                let escaped = orch_proto::path::escape_controls(&path.to_string_lossy());
                assert!(shown.contains(&format!("`{escaped}`")), "{shown:?}");
            }
        }
    }

    #[test]
    fn relocation_classifies_a_moved_and_copied_fixture_without_writes() {
        let fixture = tempfile::tempdir().unwrap();
        let recorded = fixture.path().join("recorded");
        let current = fixture.path().join("current");
        fs::create_dir(&recorded).unwrap();
        fs::write(recorded.join(".orch-project"), b"prj_one\n").unwrap();
        assert_eq!(
            classify_relocation("prj_one", &recorded, &recorded, RecordedPointer::Absent),
            Ok(Relocation::Unchanged)
        );

        fs::rename(&recorded, &current).unwrap();
        fs::create_dir(&recorded).unwrap();
        let root = ConfinedDir::open(&recorded).unwrap();
        let check = || {
            classify_relocation(
                "prj_one",
                &recorded,
                &current,
                observe_recorded_pointer(&root),
            )
        };
        assert_eq!(check(), Ok(Relocation::Moved));
        assert_eq!(fs::read_dir(&recorded).unwrap().count(), 0);

        let pointer = recorded.join(".orch-project");
        fs::write(&pointer, b"prj_one\n").unwrap();
        assert_eq!(
            check(),
            Err(RelocationRefused::Copied {
                recorded: recorded.clone(),
                current: current.clone(),
            })
        );
        assert_eq!(fs::read(&pointer).unwrap(), b"prj_one\n");

        fs::write(&pointer, b"ambiguous pointer\n").unwrap();
        assert_eq!(
            check(),
            Err(RelocationRefused::Indeterminate {
                recorded: recorded.clone(),
                current: current.clone(),
                kind: io::ErrorKind::InvalidData,
            })
        );
        assert_eq!(fs::read(&pointer).unwrap(), b"ambiguous pointer\n");
        assert_eq!(
            fs::read(current.join(".orch-project")).unwrap(),
            b"prj_one\n"
        );
        assert_eq!(fs::read_dir(&recorded).unwrap().count(), 1);
        assert_eq!(fs::read_dir(&current).unwrap().count(), 1);
    }

    #[test]
    fn observation_preserves_the_project_id() {
        let dir = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(dir.path()).unwrap();
        let pointer = dir.path().join(".orch-project");
        let longest = "a".repeat(63);
        for id in ["prj_one", "Prj-2_other", "a", &longest] {
            fs::write(&pointer, format!("{id}\n")).unwrap();
            let observed = observe_recorded_pointer(&root);
            assert_eq!(observed, RecordedPointer::Project(id.into()));
            if id == "prj_one" {
                assert!(matches!(
                    classify(observed),
                    Err(RelocationRefused::Copied { .. })
                ));
            } else {
                assert_eq!(classify(observed), Ok(Relocation::Moved));
            }
        }
    }

    #[test]
    fn observation_reports_a_missing_entry_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(dir.path()).unwrap();
        assert_eq!(observe_recorded_pointer(&root), RecordedPointer::Absent);
    }

    #[test]
    fn observation_rejects_malformed_and_oversized_pointers() {
        let dir = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(dir.path()).unwrap();
        let pointer = dir.path().join(".orch-project");
        let oversized_id = format!("{}\n", "a".repeat(64));
        let oversized_file = format!("{}\nx", "a".repeat(63));
        for bytes in [
            b"".as_slice(),
            b"\n",
            b"prj_one",
            b"prj_one\r\n",
            b"prj_one\nprj_two\n",
            b"prj/one\n",
            b"prj one\n",
            b"prj\0one\n",
            b"\xff\n",
            oversized_id.as_bytes(),
            oversized_file.as_bytes(),
        ] {
            fs::write(&pointer, bytes).unwrap();
            assert_eq!(
                observe_recorded_pointer(&root),
                RecordedPointer::Indeterminate(io::ErrorKind::InvalidData),
                "{bytes:?}"
            );
        }
    }

    #[test]
    fn observation_refuses_links_and_non_regular_entries() {
        let dir = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(dir.path()).unwrap();
        let pointer = dir.path().join(".orch-project");
        let target = dir.path().join("target");
        fs::write(&target, b"prj_one\n").unwrap();
        let invalid = RecordedPointer::Indeterminate(io::ErrorKind::InvalidData);

        symlink(&target, &pointer).unwrap();
        assert_eq!(observe_recorded_pointer(&root), invalid);
        fs::remove_file(&target).unwrap();
        assert_eq!(observe_recorded_pointer(&root), invalid);
        fs::remove_file(&pointer).unwrap();

        fs::write(&target, b"prj_one\n").unwrap();
        fs::hard_link(&target, &pointer).unwrap();
        assert_eq!(observe_recorded_pointer(&root), invalid);
        fs::remove_file(&pointer).unwrap();

        fs::create_dir(&pointer).unwrap();
        assert_eq!(observe_recorded_pointer(&root), invalid);
    }

    #[test]
    fn a_read_failure_stays_indeterminate_even_after_a_valid_prefix() {
        struct FailedRead(io::ErrorKind);

        impl Read for FailedRead {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(self.0.into())
            }
        }

        for kind in [io::ErrorKind::Other, io::ErrorKind::NotFound] {
            let file = b"prj_two\n".as_slice().chain(FailedRead(kind));
            assert_eq!(
                read_recorded_pointer(file),
                RecordedPointer::Indeterminate(kind)
            );
        }
    }

    #[test]
    fn a_not_found_after_the_open_is_indeterminate_and_refused() {
        let failed = Err(ConfinedError::Io(io::ErrorKind::NotFound.into()));
        let observed = recorded_pointer(failed);
        assert_eq!(
            observed,
            RecordedPointer::Indeterminate(io::ErrorKind::NotFound)
        );
        assert!(matches!(
            classify(observed),
            Err(RelocationRefused::Indeterminate { .. })
        ));
    }

    #[test]
    fn a_pointer_denied_to_the_reader_is_indeterminate() {
        // Root can read mode-000 files. The non-root test run exercises denial.
        if nix::unistd::geteuid().is_root() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(dir.path()).unwrap();
        let pointer = dir.path().join(".orch-project");
        fs::write(&pointer, b"prj_two\n").unwrap();
        fs::set_permissions(&pointer, fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(
            observe_recorded_pointer(&root),
            RecordedPointer::Indeterminate(io::ErrorKind::PermissionDenied)
        );
    }
}
