//! Read-only status observations over the startup-bound legacy directory.

use std::io::Read;
use std::time::Instant;

use super::*;

/// The reason an entire comparison has no value. No filesystem or stored
/// diagnostic text is carried to the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LegacyStatusError {
    #[error("no import recorded")]
    NoImport,
    #[error("unsafe legacy entry")]
    UnsafeEntry,
    #[error("legacy root changed")]
    RootChanged,
    #[error("could not read legacy files")]
    ReadFailed,
    #[error("legacy comparison timed out")]
    TimedOut,
    #[error("legacy comparison limit reached")]
    LimitReached,
    #[error("legacy comparison stopped")]
    Stopped,
}

/// The result for a single recorded file. Absence carries no byte count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyState {
    Unchanged { bytes: u64 },
    Changed { bytes: u64 },
    Absent,
}

/// A fixed legacy name and what was observed through the bound directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LegacyFileStatus {
    pub name: &'static str,
    pub state: LegacyState,
}

/// Holds the project and the identity of its startup legacy directory.
pub struct BoundLegacyState {
    root: ConfinedDir,
    orch: Option<ConfinedDir>,
}

type Result<T> = std::result::Result<T, LegacyStatusError>;
use LegacyStatusError::{LimitReached, ReadFailed, RootChanged, Stopped, TimedOut, UnsafeEntry};

impl BoundLegacyState {
    /// Bind from the runtime's trusted project root, before serving requests.
    pub fn bind(project: &Path) -> Result<Self> {
        let (root, orch) = open_project(project).map_err(|error| match error {
            LegacyChangeError::Refused { .. } => UnsafeEntry,
            LegacyChangeError::Source { source, .. } => read_error(source),
            LegacyChangeError::Manifest => ReadFailed,
        })?;
        Ok(Self { root, orch })
    }

    /// Read only recorded names in their contract order, using the clock and
    /// Stop signal supplied by the owner. Call this on a blocking thread.
    pub fn compare(
        &self,
        recorded: &[LegacyFile],
        deadline: Instant,
        now: impl Fn() -> Instant,
        stopped: impl Fn() -> bool,
    ) -> Result<Vec<LegacyFileStatus>> {
        let check = || {
            if stopped() {
                Err(Stopped)
            } else if now() >= deadline {
                Err(TimedOut)
            } else {
                Ok(())
            }
        };
        check()?;
        let result = self.compare_checked(recorded, ENTRY_LIMIT, &check);
        check()?;
        result
    }

    fn compare_checked(
        &self,
        recorded: &[LegacyFile],
        limit: u64,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Vec<LegacyFileStatus>> {
        let orch = self.current_orch()?;
        let mut files = Vec::with_capacity(LEGACY_PATHS.len());
        for name in LEGACY_PATHS {
            check()?;
            if let Some(fact) = recorded.iter().find(|fact| fact.path == name) {
                let state = match orch {
                    Some(dir) => compare_file(dir, name, fact, limit, check)?,
                    None => LegacyState::Absent,
                };
                files.push(LegacyFileStatus { name, state });
            }
        }
        // Revalidate the root even when its absence was the only observation.
        // A concurrent removal invalidates any bytes gathered under its old name.
        if self.current_orch()?.is_some() != orch.is_some() {
            return Err(RootChanged);
        }
        Ok(files)
    }

    fn current_orch(&self) -> Result<Option<&ConfinedDir>> {
        let name = OsStr::new(".orchestry");
        let found = lookup_kind(&self.root, name)?;
        match (&self.orch, found) {
            (_, None) => Ok(None),
            (Some(dir), Some(Kind::Directory)) => match self.root.check_held_dir(name, dir) {
                Ok(()) => Ok(Some(dir)),
                Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    Ok(None)
                }
                Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::InvalidData => {
                    Err(RootChanged)
                }
                Err(error) => Err(read_error(error)),
            },
            _ => Err(RootChanged),
        }
    }
}

fn read_error(error: ConfinedError) -> LegacyStatusError {
    match error {
        ConfinedError::Symlink(_) | ConfinedError::WrongType(_) | ConfinedError::HardLink(_) => {
            UnsafeEntry
        }
        ConfinedError::InvalidName(_) | ConfinedError::Io(_) => ReadFailed,
    }
}

fn lookup_kind(dir: &ConfinedDir, name: &OsStr) -> Result<Option<Kind>> {
    match kind(dir, name) {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(ReadFailed),
    }
}

fn listed_kind(
    dir: &ConfinedDir,
    name: &OsStr,
    limit: u64,
    check: &dyn Fn() -> Result<()>,
) -> Result<Option<Kind>> {
    check()?;
    let mut listing = dir.entries_preserving_atime().map_err(read_error)?;
    let mut entries = listing.iter();
    let mut remaining = limit;
    let mut present = false;
    loop {
        check()?;
        let Some(entry) = entries.next() else { break };
        let entry = entry.map_err(|_| ReadFailed)?;
        let entry = entry.file_name().to_bytes();
        if matches!(entry, b"." | b"..") {
            continue;
        }
        remaining = remaining.checked_sub(1).ok_or(LimitReached)?;
        present |= entry == name.as_encoded_bytes();
    }
    if present {
        lookup_kind(dir, name)
    } else {
        Ok(None)
    }
}

fn compare_file(
    orch: &ConfinedDir,
    path: &'static str,
    fact: &LegacyFile,
    limit: u64,
    check: &dyn Fn() -> Result<()>,
) -> Result<LegacyState> {
    let parent = match path.split_once('/') {
        Some((parent, name)) => {
            let parent = OsStr::new(parent);
            let Some(found) = listed_kind(orch, parent, limit, check)? else {
                return Ok(LegacyState::Absent);
            };
            if found.why_not_directory().is_some() {
                return Err(UnsafeEntry);
            }
            match orch.open_dir(parent) {
                Ok(dir) => Some((parent, dir, name)),
                Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok(LegacyState::Absent);
                }
                Err(error) => return Err(read_error(error)),
            }
        }
        None => None,
    };
    let (dir, name) = parent
        .as_ref()
        .map_or((orch, path), |(_, dir, name)| (dir, *name));
    let name = OsStr::new(name);
    let Some(found) = listed_kind(dir, name, limit, check)? else {
        return Ok(LegacyState::Absent);
    };
    if found.why_not_file().is_some() {
        return Err(UnsafeEntry);
    }
    check()?;
    let file = match dir.open_legacy_file_preserving_atime(name) {
        Ok(file) => file,
        Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(LegacyState::Absent);
        }
        Err(error) => return Err(read_error(error)),
    };
    let stamp = || file.metadata().map(FileStamp::from).map_err(|_| ReadFailed);
    let before = stamp()?;
    if before.links != 1 {
        return Err(UnsafeEntry);
    }
    let bytes = before.size;
    let unchanged = bytes == fact.size && hash(&file, bytes, check)? == fact.sha256;
    if let Some((parent, dir, _)) = &parent {
        orch.check_held_dir(parent, dir).map_err(read_error)?;
    }
    dir.check_held_entry(name, &file).map_err(read_error)?;
    if stamp()? != before {
        return Err(ReadFailed);
    }
    Ok(if unchanged {
        LegacyState::Unchanged { bytes }
    } else {
        LegacyState::Changed { bytes }
    })
}

fn hash(file: &std::fs::File, bytes: u64, check: &dyn Fn() -> Result<()>) -> Result<String> {
    let limit = Limits::JSON.bytes;
    if bytes > limit as u64 {
        return Err(LimitReached);
    }
    let mut read_bytes = 0;
    let mut file = file;
    let read = CheckedRead(|buffer: &mut [u8]| {
        check().map_err(io::Error::other)?;
        let count = file.read(buffer)?;
        read_bytes += count;
        Ok(count)
    });
    hash_bounded(read, limit).map_err(|error| {
        if let Some(reason) = error
            .get_ref()
            .and_then(|cause| cause.downcast_ref::<LegacyStatusError>())
        {
            *reason
        } else if read_bytes > limit {
            LimitReached
        } else {
            ReadFailed
        }
    })
}

struct CheckedRead<F>(F);

impl<F: FnMut(&mut [u8]) -> io::Result<usize>> Read for CheckedRead<F> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0(buffer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::{
        cell::Cell,
        fs,
        time::{Duration, SystemTime},
    };

    fn fixture() -> (tempfile::TempDir, Vec<LegacyFile>) {
        let root = tempfile::tempdir().expect("invented legacy project");
        fs::create_dir_all(root.path().join(".orchestry/tasks"))
            .expect("create legacy directories");
        let files = ["state.json", "tasks/_index.json"].map(|path| {
            fs::write(root.path().join(".orchestry").join(path), b"old")
                .expect("write invented file");
            LegacyFile {
                path: path.into(),
                size: 3,
                sha256: format!("{:x}", Sha256::digest(b"old")),
            }
        });
        (root, files.into())
    }

    fn compare(
        binding: &BoundLegacyState,
        records: &[LegacyFile],
    ) -> Result<Vec<LegacyFileStatus>> {
        let start = Instant::now();
        binding.compare(records, start + Duration::from_secs(5), || start, || false)
    }

    #[test]
    fn reports_recorded_current_sizes_and_absences_without_updating_access_times() {
        let (root, mut records) = fixture();
        let binding = BoundLegacyState::bind(root.path()).expect("bind invented project");
        records.reverse();
        let orch = root.path().join(".orchestry");
        let state = orch.join("state.json");
        let tasks = orch.join("tasks");
        let index = tasks.join("_index.json");
        fs::write(orch.join("unrecorded"), b"ignored").expect("write unrecorded file");
        fs::write(&state, b"new").expect("write same-size edit");
        let stale = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
        for path in [&orch, &state, &tasks, &index] {
            fs::File::open(path)
                .expect("open fixture for setup")
                .set_times(fs::FileTimes::new().set_accessed(stale))
                .expect("set stale atime");
        }
        assert_eq!(
            compare(&binding, &records).expect("observe both recorded files"),
            [
                LegacyFileStatus {
                    name: "state.json",
                    state: LegacyState::Changed { bytes: 3 }
                },
                LegacyFileStatus {
                    name: "tasks/_index.json",
                    state: LegacyState::Unchanged { bytes: 3 }
                },
            ]
        );
        for path in [&orch, &state, &tasks, &index] {
            assert_eq!(
                fs::metadata(path)
                    .expect("metadata")
                    .accessed()
                    .expect("atime"),
                stale
            );
        }
        fs::write(&state, b"").expect("truncate fixture");
        fs::remove_file(&index).expect("remove invented index");
        assert_eq!(
            compare(&binding, &records).expect("absent file")[1].state,
            LegacyState::Absent
        );
        fs::remove_dir(&tasks).expect("remove invented directory");
        let result = compare(&binding, &records).expect("absent directory");
        assert_eq!(result[0].state, LegacyState::Changed { bytes: 0 });
        assert_eq!(result[1].state, LegacyState::Absent);
        fs::rename(&orch, root.path().join("moved")).expect("move invented legacy root");
        assert!(
            compare(&binding, &records)
                .expect("absent root")
                .iter()
                .all(|file| file.state == LegacyState::Absent)
        );
        fs::create_dir(&orch).expect("replace legacy root");
        assert_eq!(compare(&binding, &records), Err(RootChanged));
    }

    #[test]
    fn refuses_unsafe_entries_and_discards_partial_results_on_limits_or_stop() {
        let (root, records) = fixture();
        let binding = BoundLegacyState::bind(root.path()).expect("bind invented project");
        let start = Instant::now();
        let deadline = start + Duration::from_secs(5);
        let steps = Cell::new(0);
        let now = || {
            steps.set(steps.get() + 1);
            if steps.get() < 6 { start } else { deadline }
        };
        assert_eq!(
            binding.compare(&records, deadline, now, || false),
            Err(TimedOut)
        );
        assert_eq!(
            binding.compare(&records, start, || start, || true),
            Err(Stopped)
        );
        assert_eq!(
            binding.compare_checked(&records, 0, &|| Ok(())),
            Err(LimitReached)
        );
        let orch = root.path().join(".orchestry");
        let index = orch.join("tasks/_index.json");
        let target = orch.join("state.json");
        fs::remove_file(&index).expect("replace own index");
        std::os::unix::fs::symlink(&target, &index).expect("synthetic symlink");
        assert_eq!(compare(&binding, &records), Err(UnsafeEntry));
        fs::remove_file(&index).expect("remove own symlink");
        nix::unistd::mkfifo(&index, nix::sys::stat::Mode::S_IRUSR).expect("synthetic FIFO");
        assert_eq!(compare(&binding, &records), Err(UnsafeEntry));
        fs::remove_file(&index).expect("remove own FIFO");
        fs::write(&index, b"old").expect("replace own index");
        fs::hard_link(&index, root.path().join("second-link")).expect("synthetic hard link");
        assert_eq!(compare(&binding, &records), Err(UnsafeEntry));
    }
}
