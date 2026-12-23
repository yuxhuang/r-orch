//! The read-only comparison of R121: has the 1.0 state changed since a finished import
//! recorded it? Nothing calls it yet; the start check and `orch db status` do not use it.
//!
//! It compares the recorded facts and no others. A file that is gone is no difference,
//! and a legacy file with no recorded fact is not looked at. Files are found by the same
//! bounded listing the importer uses (R103), and nothing is written. All of it is
//! blocking work, so an async caller runs it on a blocking thread.

use super::source::{Kind, contains_bounded, kind};
use super::{ENTRY_LIMIT, hash_bounded};
use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use crate::import::completion::{LEGACY_PATHS, LegacyFile};
use crate::import::document::Limits;
use std::ffi::OsStr;
use std::io;
use std::path::Path;

/// Why the comparison has no answer. A caller must not read any of these as "unchanged".
/// Paths are the fixed ones relative to `.orchestry/`, or a directory on the way to one,
/// the project's own included.
#[derive(Debug, thiserror::Error)]
pub enum LegacyChangeError {
    #[error("invalid legacy file manifest")]
    Manifest,
    #[error("{path}: {why}")]
    Refused {
        path: &'static str,
        why: &'static str,
    },
    #[error("{path}: {source}")]
    Source {
        path: &'static str,
        source: ConfinedError,
    },
}

/// The recorded files of `project` whose size or SHA-256 differ now, in the order of
/// [`LEGACY_PATHS`]. Empty means that nothing recorded has changed.
pub fn changed_legacy_files(
    project: &Path,
    recorded: &[LegacyFile],
) -> Result<Vec<&'static str>, LegacyChangeError> {
    compare(project, recorded, ENTRY_LIMIT)
}

fn compare(
    project: &Path,
    recorded: &[LegacyFile],
    entry_limit: u64,
) -> Result<Vec<&'static str>, LegacyChangeError> {
    for (index, fact) in recorded.iter().enumerate() {
        if fact.validate().is_err() || recorded[..index].iter().any(|f| f.path == fact.path) {
            return Err(LegacyChangeError::Manifest);
        }
    }
    let root = ConfinedDir::open(project).map_err(|source| LegacyChangeError::Source {
        path: "project directory",
        source,
    })?;
    let orch = match kind(&root, OsStr::new(".orchestry")) {
        Ok(found) => directory(&root, ".orchestry", found)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(LegacyChangeError::Source {
                path: ".orchestry",
                source: error.into(),
            });
        }
    };
    let mut changed = Vec::new();
    for path in LEGACY_PATHS {
        let Some(fact) = recorded.iter().find(|f| f.path == path) else {
            continue;
        };
        if differs(&orch, path, fact, entry_limit)? {
            changed.push(path);
        }
    }
    Ok(changed)
}

/// Whether the file at `path` is there and is not what `fact` recorded.
fn differs(
    orch: &ConfinedDir,
    path: &'static str,
    fact: &LegacyFile,
    entry_limit: u64,
) -> Result<bool, LegacyChangeError> {
    let failed = |source| LegacyChangeError::Source { path, source };
    let subdirectory;
    let (dir, name) = match path.split_once('/') {
        None => (orch, path),
        Some((parent, name)) => {
            let Some(found) = listed(orch, parent, parent, entry_limit)? else {
                return Ok(false);
            };
            subdirectory = directory(orch, parent, found)?;
            (&subdirectory, name)
        }
    };
    let Some(found) = listed(dir, name, path, entry_limit)? else {
        return Ok(false);
    };
    // Asked before the open, so that a special file is never opened (R103).
    if let Some(why) = found.why_not_file() {
        return Err(LegacyChangeError::Refused { path, why });
    }
    let file = dir.open_file(name, FileAccess::Untrusted).map_err(failed)?;
    if file.metadata().map_err(|e| failed(e.into()))?.len() != fact.size {
        return Ok(true);
    }
    let hash = hash_bounded(file, Limits::JSON.bytes).map_err(|e| failed(e.into()))?;
    Ok(hash != fact.sha256)
}

/// Opens the directory `name`, of kind `found`, without following a link.
fn directory(
    parent: &ConfinedDir,
    name: &'static str,
    found: Kind,
) -> Result<ConfinedDir, LegacyChangeError> {
    if let Some(why) = found.why_not_directory() {
        return Err(LegacyChangeError::Refused { path: name, why });
    }
    parent
        .open_dir(name)
        .map_err(|source| LegacyChangeError::Source { path: name, source })
}

/// The kind of `name` in `dir` if the bounded listing shows it (R103). `None` is gone.
fn listed(
    dir: &ConfinedDir,
    name: &'static str,
    path: &'static str,
    entry_limit: u64,
) -> Result<Option<Kind>, LegacyChangeError> {
    let failed = |e: io::Error| LegacyChangeError::Source {
        path,
        source: e.into(),
    };
    let (present, over) = contains_bounded(dir, OsStr::new(name), entry_limit).map_err(failed)?;
    if over {
        return Err(LegacyChangeError::Refused {
            path,
            why: "more entries than the listing limit",
        });
    }
    if !present {
        return Ok(None);
    }
    kind(dir, OsStr::new(name)).map(Some).map_err(failed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use std::fs;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    /// A synthetic project that holds all six legacy files, and the facts an import of it
    /// would have recorded.
    fn project() -> (tempfile::TempDir, Vec<LegacyFile>) {
        let root = tempfile::tempdir().unwrap();
        let facts = LEGACY_PATHS
            .iter()
            .map(|path| {
                let bytes = format!("synthetic {path}").into_bytes();
                let file = file(root.path(), path);
                fs::create_dir_all(file.parent().unwrap()).unwrap();
                fs::write(file, &bytes).unwrap();
                fact(path, &bytes)
            })
            .collect();
        (root, facts)
    }

    fn file(project: &Path, path: &str) -> std::path::PathBuf {
        project.join(".orchestry").join(path)
    }

    fn fact(path: &str, bytes: &[u8]) -> LegacyFile {
        LegacyFile {
            path: path.into(),
            size: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        }
    }

    /// Changes one byte and keeps the length.
    fn rewrite_same_size(project: &Path, path: &str) {
        let mut bytes = fs::read(file(project, path)).unwrap();
        bytes[0] ^= 1;
        fs::write(file(project, path), bytes).unwrap();
    }

    type Snapshot = BTreeMap<std::path::PathBuf, (u32, u64, (i64, i64), (i64, i64), Vec<u8>)>;

    /// Every entry below `root`: mode, length, both change times and content.
    fn snapshot(root: &Path) -> Snapshot {
        let mut seen = Snapshot::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(path) = pending.pop() {
            let meta = fs::symlink_metadata(&path).unwrap();
            let content = if meta.is_dir() {
                pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
                Vec::new()
            } else if meta.is_file() {
                fs::read(&path).unwrap()
            } else {
                Vec::new()
            };
            seen.insert(
                path,
                (
                    meta.mode(),
                    meta.len(),
                    (meta.mtime(), meta.mtime_nsec()),
                    (meta.ctime(), meta.ctime_nsec()),
                    content,
                ),
            );
        }
        seen
    }

    fn refused(project: &Path, facts: &[LegacyFile]) -> (&'static str, &'static str) {
        match changed_legacy_files(project, facts) {
            Err(LegacyChangeError::Refused { path, why }) => (path, why),
            other => panic!("not refused: {other:?}"),
        }
    }

    #[test]
    fn unchanged_files_are_no_difference_in_any_fact_order() {
        let (root, mut facts) = project();
        assert!(
            changed_legacy_files(root.path(), &facts)
                .unwrap()
                .is_empty()
        );
        facts.reverse();
        // Rewriting the same bytes moves the times and is still no difference.
        fs::write(file(root.path(), "state.json"), b"synthetic state.json").unwrap();
        assert!(
            changed_legacy_files(root.path(), &facts)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_change_of_the_same_size_is_reported_for_every_recorded_file() {
        for path in LEGACY_PATHS {
            let (root, facts) = project();
            rewrite_same_size(root.path(), path);
            assert_eq!(changed_legacy_files(root.path(), &facts).unwrap(), [path]);
        }
    }

    #[test]
    fn a_change_of_size_is_reported_and_the_report_is_only_the_fixed_paths() {
        let (root, mut facts) = project();
        for (index, path) in LEGACY_PATHS.iter().enumerate() {
            let bytes: &[u8] = if index % 2 == 0 {
                b""
            } else {
                b"canary content that is much longer than what was recorded"
            };
            fs::write(file(root.path(), path), bytes).unwrap();
        }
        for n in 0..50 {
            fs::write(file(root.path(), &format!("tasks/canary-{n}.yml")), b"x").unwrap();
        }
        facts.reverse();
        assert_eq!(
            changed_legacy_files(root.path(), &facts).unwrap(),
            LEGACY_PATHS
        );
    }

    #[test]
    fn a_file_directory_or_state_directory_that_is_gone_is_no_difference() {
        let (root, facts) = project();
        fs::remove_file(file(root.path(), "state.json")).unwrap();
        assert!(
            changed_legacy_files(root.path(), &facts)
                .unwrap()
                .is_empty()
        );
        fs::remove_dir_all(file(root.path(), "tasks")).unwrap();
        assert!(
            changed_legacy_files(root.path(), &facts)
                .unwrap()
                .is_empty()
        );
        // What is still there is still compared.
        rewrite_same_size(root.path(), "goals/_index.json");
        assert_eq!(
            changed_legacy_files(root.path(), &facts).unwrap(),
            ["goals/_index.json"]
        );
        fs::remove_dir_all(root.path().join(".orchestry")).unwrap();
        assert!(
            changed_legacy_files(root.path(), &facts)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_file_with_no_recorded_fact_is_not_compared() {
        let (root, facts) = project();
        let only_state: Vec<_> = facts
            .into_iter()
            .filter(|f| f.path == "state.json")
            .collect();
        rewrite_same_size(root.path(), "tasks/_index.json");
        assert!(
            changed_legacy_files(root.path(), &only_state)
                .unwrap()
                .is_empty()
        );
        fs::remove_file(file(root.path(), "agents/_index.json")).unwrap();
        fs::create_dir(file(root.path(), "agents/_index.json")).unwrap();
        assert!(
            changed_legacy_files(root.path(), &only_state)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn an_entry_that_is_not_a_single_link_regular_file_is_refused() {
        let path = "tasks/_index.json";
        let outside = tempfile::tempdir().unwrap();
        // The target holds the recorded bytes: following it would answer "unchanged".
        let target = outside.path().join("target");
        fs::write(&target, format!("synthetic {path}")).unwrap();

        let (root, facts) = project();
        let entry = file(root.path(), path);
        fs::remove_file(&entry).unwrap();
        symlink(&target, &entry).unwrap();
        assert_eq!(refused(root.path(), &facts), (path, "a symbolic link"));

        fs::remove_file(&entry).unwrap();
        fs::hard_link(&target, &entry).unwrap();
        assert_eq!(
            refused(root.path(), &facts),
            (path, "a file with more than one hard link")
        );

        fs::remove_file(&entry).unwrap();
        nix::unistd::mkfifo(&entry, nix::sys::stat::Mode::S_IRWXU).unwrap();
        assert_eq!(refused(root.path(), &facts), (path, "a FIFO"));

        fs::remove_file(&entry).unwrap();
        fs::create_dir(&entry).unwrap();
        assert_eq!(
            refused(root.path(), &facts),
            (path, "a directory where a file is expected")
        );
    }

    #[test]
    fn a_directory_that_is_a_link_or_a_file_is_refused() {
        for (directory, shown) in [("tasks", "tasks"), ("", ".orchestry")] {
            let (root, facts) = project();
            let entry = root.path().join(".orchestry").join(directory);
            let entry = entry.components().collect::<std::path::PathBuf>();
            let moved = root.path().join("moved");
            fs::rename(&entry, &moved).unwrap();
            // The link leads to an unchanged copy and is still not followed.
            symlink(&moved, &entry).unwrap();
            assert_eq!(refused(root.path(), &facts), (shown, "a symbolic link"));
            fs::remove_file(&entry).unwrap();
            fs::write(&entry, b"").unwrap();
            assert_eq!(
                refused(root.path(), &facts),
                (shown, "a file where a directory is expected")
            );
        }
    }

    #[test]
    fn a_file_that_cannot_be_read_is_an_error() {
        let (root, facts) = project();
        let entry = file(root.path(), "state.json");
        fs::set_permissions(&entry, fs::Permissions::from_mode(0o000)).unwrap();
        match changed_legacy_files(root.path(), &facts) {
            Err(LegacyChangeError::Source {
                path: "state.json",
                source: ConfinedError::Io(error),
            }) => assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn a_missing_project_is_an_error() {
        let (root, facts) = project();
        assert!(matches!(
            changed_legacy_files(&root.path().join("absent"), &facts),
            Err(LegacyChangeError::Source {
                path: "project directory",
                ..
            })
        ));
    }

    #[test]
    fn a_file_over_the_import_byte_bound_is_not_hashed_to_the_end() {
        let (root, mut facts) = project();
        let size = Limits::JSON.bytes as u64 + 1;
        fs::File::options()
            .write(true)
            .open(file(root.path(), "state.json"))
            .unwrap()
            .set_len(size)
            .unwrap();
        // With another recorded size the file differs without being read.
        assert_eq!(
            changed_legacy_files(root.path(), &facts).unwrap(),
            ["state.json"]
        );
        // No import records such a size, so this manifest gets no answer.
        facts.iter_mut().for_each(|f| {
            if f.path == "state.json" {
                f.size = size;
            }
        });
        assert!(matches!(
            changed_legacy_files(root.path(), &facts),
            Err(LegacyChangeError::Source {
                path: "state.json",
                ..
            })
        ));
    }

    #[test]
    fn a_listing_over_the_limit_is_refused() {
        let (root, facts) = project();
        // `.orchestry` holds six names.
        assert_eq!(compare(root.path(), &facts, 6).unwrap(), [""; 0]);
        assert!(matches!(
            compare(root.path(), &facts, 5),
            Err(LegacyChangeError::Refused {
                why: "more entries than the listing limit",
                ..
            })
        ));
    }

    #[test]
    fn an_invalid_manifest_is_refused_before_the_source_is_touched() {
        let good = fact("state.json", b"x");
        let absent = Path::new("/nonexistent/synthetic-project");
        let mut outside = good.clone();
        outside.path = "../state.json".into();
        let mut hash = good.clone();
        hash.sha256 = "A".repeat(64);
        for facts in [vec![outside], vec![hash], vec![good.clone(), good]] {
            assert!(matches!(
                changed_legacy_files(absent, &facts),
                Err(LegacyChangeError::Manifest)
            ));
        }
    }

    #[test]
    fn the_comparison_writes_nothing() {
        let (root, facts) = project();
        rewrite_same_size(root.path(), "state.json");
        fs::remove_file(file(root.path(), "context/_index.json")).unwrap();
        // Read-only modes, so that an open for writing would fail as well.
        for path in LEGACY_PATHS {
            let entry = file(root.path(), path);
            if entry.exists() {
                fs::set_permissions(entry, fs::Permissions::from_mode(0o400)).unwrap();
            }
        }
        let before = snapshot(root.path());
        assert_eq!(
            changed_legacy_files(root.path(), &facts).unwrap(),
            ["state.json"]
        );
        assert_eq!(snapshot(root.path()), before);
    }
}
