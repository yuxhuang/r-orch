//! Confined, read-only observations of the recorded 1.0 files for R121.
//!
//! It compares the recorded facts and no others. A file that is gone is no difference,
//! and a legacy file with no recorded fact is not looked at. Files are found by the same
//! bounded listing the importer uses (R103), and nothing is written. All of it is
//! blocking work, so an async caller runs it on a blocking thread.

use super::source::{Kind, contains_bounded, kind};
use super::{ENTRY_LIMIT, hash_bounded};
use crate::data_dir::confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess};
use crate::import::completion::{LEGACY_PATHS, LegacyFile};
use crate::import::document::Limits;
use std::ffi::OsStr;
use std::io::{self, Seek};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

#[cfg(target_os = "linux")]
mod status;
#[cfg(target_os = "linux")]
pub use status::{BoundLegacyState, LegacyFileStatus, LegacyState, LegacyStatusError};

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
    let (_root, orch) = open_project(project)?;
    let Some(orch) = orch else {
        return Ok(Vec::new());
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

fn open_project(project: &Path) -> Result<(ConfinedDir, Option<ConfinedDir>), LegacyChangeError> {
    let root = ConfinedDir::open(project).map_err(|source| LegacyChangeError::Source {
        path: "project directory",
        source,
    })?;
    let orch = match kind(&root, OsStr::new(".orchestry")) {
        Ok(found) => Some(directory(&root, ".orchestry", found)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => {
            return Err(LegacyChangeError::Source {
                path: ".orchestry",
                source: error.into(),
            });
        }
    };
    Ok((root, orch))
}

/// Whether the file at `path` is there and is not what `fact` recorded.
fn differs(
    orch: &ConfinedDir,
    path: &'static str,
    fact: &LegacyFile,
    entry_limit: u64,
) -> Result<bool, LegacyChangeError> {
    let failed = |source| LegacyChangeError::Source { path, source };
    let changed = with_file(orch, path, entry_limit, |_, _, file| {
        if file.metadata().map_err(|error| failed(error.into()))?.len() != fact.size {
            return Ok(true);
        }
        let hash = hash_bounded(file, Limits::JSON.bytes).map_err(|error| failed(error.into()))?;
        Ok(hash != fact.sha256)
    })?;
    Ok(changed.unwrap_or(false))
}

fn with_file<T>(
    orch: &ConfinedDir,
    path: &'static str,
    entry_limit: u64,
    read: impl FnOnce(&ConfinedDir, &OsStr, std::fs::File) -> Result<T, LegacyChangeError>,
) -> Result<Option<T>, LegacyChangeError> {
    let failed = |source| LegacyChangeError::Source { path, source };
    let subdirectory;
    let (dir, name) = match path.split_once('/') {
        None => (orch, path),
        Some((parent, name)) => {
            let Some(found) = listed(orch, parent, parent, entry_limit)? else {
                return Ok(None);
            };
            subdirectory = directory(orch, parent, found)?;
            (&subdirectory, name)
        }
    };
    let Some(found) = listed(dir, name, path, entry_limit)? else {
        return Ok(None);
    };
    // Refuse special entries before trying to open them (R103).
    if let Some(why) = found.why_not_file() {
        return Err(LegacyChangeError::Refused { path, why });
    }
    let file = dir.open_file(name, FileAccess::Untrusted).map_err(failed)?;
    read(dir, OsStr::new(name), file).map(Some)
}

#[derive(PartialEq, Eq)]
pub(crate) struct LegacyObservation {
    root: EntryIdentity,
    orch: Option<EntryIdentity>,
    files: Vec<Option<ObservedFile>>,
}

impl LegacyObservation {
    /// Retain the last recorded fact for an absent file. If it reappears,
    /// the next ordinary start still checks it.
    pub(crate) fn baseline(&self, recorded: &[LegacyFile]) -> Vec<LegacyFile> {
        self.files
            .iter()
            .zip(recorded)
            .map(|(current, old)| current.as_ref().map_or(old, |file| &file.fact).clone())
            .collect()
    }
}

#[derive(PartialEq, Eq)]
struct ObservedFile {
    directory: EntryIdentity,
    stamp: FileStamp,
    fact: LegacyFile,
}

#[derive(PartialEq, Eq)]
struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    links: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl From<std::fs::Metadata> for FileStamp {
    fn from(metadata: std::fs::Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            size: metadata.len(),
            links: metadata.nlink(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

#[cfg(test)]
type ObserveEntryHook = Box<dyn FnMut(&'static str)>;

#[cfg(test)]
thread_local! {
    static OBSERVE_ENTRY_HOOK: std::cell::RefCell<Option<ObserveEntryHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_observe_entry_hook(hook: Option<ObserveEntryHook>) {
    OBSERVE_ENTRY_HOOK.with(|slot| {
        *slot.borrow_mut() = hook;
    });
}

enum HeldEntry {
    MissingOrch,
    AbsentDir {
        parent: &'static str,
    },
    AbsentFile {
        path: &'static str,
        parent: Option<(&'static str, ConfinedDir)>,
        name: &'static str,
    },
    Present {
        path: &'static str,
        parent: Option<(&'static str, ConfinedDir)>,
        name: &'static str,
        file: std::fs::File,
        observed: ObservedFile,
    },
}

/// Observe only the already-validated manifest's fixed names. Presence is
/// retained separately from the facts so appearing or disappearing between
/// the two observations is drift even if the effective baseline is identical.
///
/// Bounded descriptors for `.orchestry`, opened subdirectories and all present
/// recorded files (at most [`LEGACY_PATHS`] entries) are retained across the
/// scan and revalidated together in an end-of-walk pass before returning.
/// Resampling alone cannot make a filesystem scan atomic with a subsequent
/// SQLite `COMMIT` against an unrelated concurrent writer; cooperative
/// exclusion of 1.0/1.1 daemons through settlement belongs to the startup
/// caller's lock custody.
pub(crate) fn observe_legacy_files(
    project: &Path,
    recorded: &[LegacyFile],
) -> Result<LegacyObservation, LegacyChangeError> {
    observe_legacy_files_with(
        project,
        recorded,
        #[cfg(test)]
        |path| {
            OBSERVE_ENTRY_HOOK.with(|slot| {
                if let Some(hook) = slot.borrow_mut().as_mut() {
                    hook(path);
                }
            });
        },
    )
}

fn observe_legacy_files_with(
    project: &Path,
    recorded: &[LegacyFile],
    #[cfg(test)] mut after_entry: impl FnMut(&'static str),
) -> Result<LegacyObservation, LegacyChangeError> {
    for (index, fact) in recorded.iter().enumerate() {
        if fact.validate().is_err() || recorded[..index].iter().any(|f| f.path == fact.path) {
            return Err(LegacyChangeError::Manifest);
        }
    }
    let (root, orch) = open_project(project)?;
    let root_id = root
        .identity()
        .map_err(|source| LegacyChangeError::Source {
            path: "project directory",
            source,
        })?;
    let orch_id = orch
        .as_ref()
        .map(ConfinedDir::identity)
        .transpose()
        .map_err(|source| LegacyChangeError::Source {
            path: ".orchestry",
            source,
        })?;
    let mut held = Vec::with_capacity(recorded.len());
    for fact in recorded {
        let path = LEGACY_PATHS
            .into_iter()
            .find(|path| *path == fact.path)
            .ok_or(LegacyChangeError::Manifest)?;
        let entry = match &orch {
            None => HeldEntry::MissingOrch,
            Some(orch) => observe_entry(orch, path, ENTRY_LIMIT)?,
        };
        held.push(entry);
        #[cfg(test)]
        after_entry(path);
    }

    // End-of-walk revalidation while every opened descriptor is still held.
    let current_root = ConfinedDir::open(project).map_err(|source| LegacyChangeError::Source {
        path: "project directory",
        source,
    })?;
    if current_root
        .identity()
        .map_err(|source| LegacyChangeError::Source {
            path: "project directory",
            source,
        })?
        != root_id
    {
        return Err(LegacyChangeError::Refused {
            path: "project directory",
            why: "changed while reading",
        });
    }
    match &orch {
        Some(orch) => root
            .check_held_dir(OsStr::new(".orchestry"), orch)
            .map_err(|source| LegacyChangeError::Source {
                path: ".orchestry",
                source,
            })?,
        None => ensure_absent_kind(&root, ".orchestry", ".orchestry")?,
    }
    for entry in &held {
        match entry {
            HeldEntry::MissingOrch => {}
            HeldEntry::AbsentDir { parent } => {
                if let Some(orch) = &orch {
                    ensure_absent(orch, parent, parent, ENTRY_LIMIT)?;
                }
            }
            HeldEntry::AbsentFile { path, parent, name } => {
                if let Some(orch) = &orch {
                    match parent {
                        Some((parent_name, subdir)) => {
                            orch.check_held_dir(OsStr::new(parent_name), subdir)
                                .map_err(|source| LegacyChangeError::Source { path, source })?;
                            ensure_absent(subdir, name, path, ENTRY_LIMIT)?;
                        }
                        None => ensure_absent(orch, name, path, ENTRY_LIMIT)?,
                    }
                }
            }
            HeldEntry::Present {
                path,
                parent,
                name,
                file,
                observed,
            } => {
                if let Some(orch) = &orch {
                    let failed = |source| LegacyChangeError::Source { path, source };
                    let dir = match parent {
                        Some((parent_name, subdir)) => {
                            orch.check_held_dir(OsStr::new(parent_name), subdir)
                                .map_err(failed)?;
                            subdir
                        }
                        None => orch,
                    };
                    dir.check_held_entry(OsStr::new(name), file)
                        .map_err(failed)?;
                    if file_stamp(file, path)? != observed.stamp {
                        return Err(LegacyChangeError::Refused {
                            path,
                            why: "changed while reading",
                        });
                    }
                    let mut handle = file;
                    handle
                        .seek(io::SeekFrom::Start(0))
                        .map_err(|error| failed(error.into()))?;
                    let sha256 = hash_bounded(handle, Limits::JSON.bytes)
                        .map_err(|error| failed(error.into()))?;
                    if sha256 != observed.fact.sha256 {
                        return Err(LegacyChangeError::Refused {
                            path,
                            why: "changed while reading",
                        });
                    }
                    dir.check_held_entry(OsStr::new(name), file)
                        .map_err(failed)?;
                    if file_stamp(file, path)? != observed.stamp {
                        return Err(LegacyChangeError::Refused {
                            path,
                            why: "changed while reading",
                        });
                    }
                }
            }
        }
    }
    if let Some(orch) = &orch {
        root.check_held_dir(OsStr::new(".orchestry"), orch)
            .map_err(|source| LegacyChangeError::Source {
                path: ".orchestry",
                source,
            })?;
    }
    let files = held
        .into_iter()
        .map(|entry| match entry {
            HeldEntry::Present { observed, .. } => Some(observed),
            HeldEntry::MissingOrch | HeldEntry::AbsentDir { .. } | HeldEntry::AbsentFile { .. } => {
                None
            }
        })
        .collect();
    Ok(LegacyObservation {
        root: root_id,
        orch: orch_id,
        files,
    })
}

fn file_stamp(file: &std::fs::File, path: &'static str) -> Result<FileStamp, LegacyChangeError> {
    file.metadata()
        .map(FileStamp::from)
        .map_err(|error| LegacyChangeError::Source {
            path,
            source: error.into(),
        })
}

fn observe_entry(
    orch: &ConfinedDir,
    path: &'static str,
    entry_limit: u64,
) -> Result<HeldEntry, LegacyChangeError> {
    let failed = |source| LegacyChangeError::Source { path, source };
    let (parent, name) = match path.split_once('/') {
        None => (None, path),
        Some((parent_name, name)) => {
            let Some(found) = listed(orch, parent_name, parent_name, entry_limit)? else {
                return Ok(HeldEntry::AbsentDir {
                    parent: parent_name,
                });
            };
            let subdir = directory(orch, parent_name, found)?;
            (Some((parent_name, subdir)), name)
        }
    };
    let dir = parent.as_ref().map_or(orch, |(_, subdir)| subdir);
    let Some(found) = listed(dir, name, path, entry_limit)? else {
        return Ok(HeldEntry::AbsentFile { path, parent, name });
    };
    if let Some(why) = found.why_not_file() {
        return Err(LegacyChangeError::Refused { path, why });
    }
    let file = dir.open_file(name, FileAccess::Untrusted).map_err(failed)?;
    let before = file_stamp(&file, path)?;
    let sha256 = hash_bounded(&file, Limits::JSON.bytes).map_err(|error| failed(error.into()))?;
    dir.check_held_entry(OsStr::new(name), &file)
        .map_err(failed)?;
    if before != file_stamp(&file, path)? {
        return Err(LegacyChangeError::Refused {
            path,
            why: "changed while reading",
        });
    }
    if let Some((parent_name, subdir)) = &parent {
        orch.check_held_dir(OsStr::new(parent_name), subdir)
            .map_err(failed)?;
    }
    let directory = dir.identity().map_err(failed)?;
    Ok(HeldEntry::Present {
        path,
        parent,
        name,
        file,
        observed: ObservedFile {
            directory,
            fact: LegacyFile {
                path: path.into(),
                size: before.size,
                sha256,
            },
            stamp: before,
        },
    })
}

fn ensure_absent(
    dir: &ConfinedDir,
    name: &'static str,
    path: &'static str,
    entry_limit: u64,
) -> Result<(), LegacyChangeError> {
    if listed(dir, name, path, entry_limit)?.is_some() {
        return Err(LegacyChangeError::Refused {
            path,
            why: "changed while reading",
        });
    }
    ensure_absent_kind(dir, name, path)
}

fn ensure_absent_kind(
    dir: &ConfinedDir,
    name: &'static str,
    path: &'static str,
) -> Result<(), LegacyChangeError> {
    match kind(dir, OsStr::new(name)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(LegacyChangeError::Refused {
            path,
            why: "changed while reading",
        }),
        Err(error) => Err(LegacyChangeError::Source {
            path,
            source: error.into(),
        }),
    }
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

    #[test]
    fn end_of_walk_revalidation_catches_mid_walk_edit_rename_and_hard_link() {
        let (root, facts) = project();
        let first = facts[0].path.as_str();
        let result = observe_legacy_files_with(root.path(), &facts, |path| {
            if path == first {
                rewrite_same_size(root.path(), first);
            }
        });
        assert!(matches!(
            result,
            Err(LegacyChangeError::Refused {
                path,
                why: "changed while reading",
            }) if path == first
        ));

        // Atomic rename replacement with identical bytes changes the inode.
        let (root, facts) = project();
        let first = facts[0].path.as_str();
        let result = observe_legacy_files_with(root.path(), &facts, |path| {
            if path == first {
                let target = file(root.path(), first);
                let bytes = fs::read(&target).expect("read original bytes");
                let replacement = root.path().join("replacement");
                fs::write(&replacement, bytes).expect("write replacement");
                fs::rename(&replacement, &target).expect("swap entry by rename");
            }
        });
        assert!(matches!(
            result,
            Err(LegacyChangeError::Source { path, .. }) if path == first
        ));

        // Adding a hard link after the initial open changes nlink.
        let (root, facts) = project();
        let first = facts[0].path.as_str();
        let result = observe_legacy_files_with(root.path(), &facts, |path| {
            if path == first {
                let alias = root.path().join("extra-link");
                fs::hard_link(file(root.path(), first), &alias).expect("add hard link");
            }
        });
        assert!(matches!(
            result,
            Err(LegacyChangeError::Refused {
                path,
                why: "changed while reading",
            }) if path == first
        ));
    }

    #[test]
    fn end_of_walk_revalidation_catches_mid_walk_appearance_of_absent_entries() {
        // Absent file appears while a later file is scanned.
        let (root, facts) = project();
        let first = facts[0].path.as_str();
        fs::remove_file(file(root.path(), first)).expect("remove earlier file");
        let result = observe_legacy_files_with(root.path(), &facts, |path| {
            if path == first {
                fs::write(file(root.path(), first), b"late").expect("create earlier file");
            }
        });
        assert!(matches!(
            result,
            Err(LegacyChangeError::Refused {
                path,
                why: "changed while reading",
            }) if path == first
        ));

        // Absent subdirectory appears while a later file is scanned.
        let (root, facts) = project();
        let first = facts[0].path.as_str();
        let subdir = first.split_once('/').expect("subdir entry").0;
        fs::remove_dir_all(root.path().join(".orchestry").join(subdir)).expect("remove subdir");
        let result = observe_legacy_files_with(root.path(), &facts, |path| {
            if path == first {
                fs::create_dir(root.path().join(".orchestry").join(subdir))
                    .expect("recreate subdir");
            }
        });
        assert!(matches!(
            result,
            Err(LegacyChangeError::Refused {
                path,
                why: "changed while reading",
            }) if path == subdir
        ));

        // Absent `.orchestry` directory appears mid-walk.
        let (root, facts) = project();
        let first = facts[0].path.as_str();
        fs::remove_dir_all(root.path().join(".orchestry")).expect("remove legacy dir");
        let result = observe_legacy_files_with(root.path(), &facts, |path| {
            if path == first {
                fs::create_dir(root.path().join(".orchestry")).expect("create legacy dir");
            }
        });
        assert!(matches!(
            result,
            Err(LegacyChangeError::Refused {
                path: ".orchestry",
                why: "changed while reading",
            })
        ));
    }
}
