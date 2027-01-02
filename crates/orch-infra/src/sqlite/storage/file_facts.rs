//! Inactive filesystem suppliers for db.status. These synchronous collectors
//! borrow owner-held directories and hold no SQLite snapshot or writer lane.
#![cfg(target_os = "linux")]

use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::time::Instant;

use nix::sys::statvfs::fstatvfs;

use crate::data_dir::{DataDir, confined::ConfinedDir};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum Unavailable {
    Absent,
    ReadFailed,
    TimedOut,
    LimitReached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) struct Stopped;

type Fact<T> = Result<T, Unavailable>;

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) struct Sizes {
    pub database_bytes: Fact<u64>,
    pub blob_bytes: Fact<u64>,
    pub wal_file_bytes: Fact<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) struct Space {
    pub data: Fact<SpaceValue>,
    pub workspaces: Fact<SpaceValue>,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) struct SpaceValue {
    pub free_bytes: u64,
    pub floor_bytes: u64,
}

pub(in crate::sqlite) struct Control<'a> {
    pub deadline: Instant,
    pub now: &'a dyn Fn() -> Instant,
    pub stopped: &'a dyn Fn() -> bool,
}

enum Interrupted {
    Stop(Stopped),
    Unavailable(Unavailable),
}

use Interrupted::Unavailable as Failure;

type Scan<T> = Result<T, Interrupted>;

impl Control<'_> {
    fn check(&self) -> Scan<()> {
        if (self.stopped)() {
            Err(Interrupted::Stop(Stopped))
        } else if (self.now)() >= self.deadline {
            Err(Failure(Unavailable::TimedOut))
        } else {
            Ok(())
        }
    }

    fn read<T>(&self, read: impl FnOnce() -> Scan<T>) -> Result<Fact<T>, Stopped> {
        let result = self.check().and_then(|()| read());
        if let Err(Interrupted::Stop(stopped)) = result {
            return Err(stopped);
        }
        match self.check().and(result) {
            Ok(value) => Ok(Ok(value)),
            Err(Failure(reason)) => Ok(Err(reason)),
            Err(Interrupted::Stop(stopped)) => Err(stopped),
        }
    }
}

pub(in crate::sqlite) fn collect_sizes(
    data: &DataDir,
    mut max_blob_entries: usize,
    control: &Control<'_>,
) -> Result<Sizes, Stopped> {
    let root = data.root();
    let database_bytes =
        control.read(|| length(root, OsStr::new("orch.db"), Unavailable::ReadFailed))?;
    let wal_file_bytes =
        control.read(|| length(root, OsStr::new("orch.db-wal"), Unavailable::Absent))?;
    let blob_bytes = control.read(|| {
        let blobs = checked_dir(root, OsStr::new("blobs"), control)?;
        let hashes = checked_dir(&blobs, OsStr::new("sha256"), control)?;
        sum_blobs(&hashes, "", &mut max_blob_entries, control)
    })?;
    Ok(Sizes {
        database_bytes,
        blob_bytes,
        wal_file_bytes,
    })
}

pub(in crate::sqlite) fn collect_space(
    data: &DataDir,
    workspaces: &ConfinedDir,
    data_floor_bytes: u64,
    workspace_floor_bytes: u64,
    control: &Control<'_>,
) -> Result<Space, Stopped> {
    space(
        data.root(),
        workspaces,
        data_floor_bytes,
        workspace_floor_bytes,
        control,
        free_bytes,
    )
}

fn space(
    data: &ConfinedDir,
    workspaces: &ConfinedDir,
    data_floor_bytes: u64,
    workspace_floor_bytes: u64,
    control: &Control<'_>,
    sample: impl Fn(&ConfinedDir) -> io::Result<u64>,
) -> Result<Space, Stopped> {
    let read = |dir, floor_bytes| {
        control.read(|| {
            let free_bytes = sample(dir).map_err(read_failed)?;
            Ok(SpaceValue {
                free_bytes,
                floor_bytes,
            })
        })
    };
    Ok(Space {
        data: read(data, data_floor_bytes)?,
        workspaces: read(workspaces, workspace_floor_bytes)?,
    })
}

fn free_bytes(dir: &ConfinedDir) -> io::Result<u64> {
    let stat = fstatvfs(dir)?;
    available_bytes(stat.fragment_size(), stat.blocks_available(), stat.blocks())
}

fn available_bytes(
    unit: impl Into<u64>,
    available: impl Into<u64>,
    total: impl Into<u64>,
) -> io::Result<u64> {
    let (unit, available, total) = (unit.into(), available.into(), total.into());
    if unit == 0 || available > total {
        return Err(io::Error::other("filesystem space unavailable"));
    }
    available
        .checked_mul(unit)
        .ok_or_else(|| io::Error::other("filesystem space overflow"))
}

fn read_failed<T>(_: T) -> Interrupted {
    Failure(Unavailable::ReadFailed)
}

fn length(dir: &ConfinedDir, name: &OsStr, missing: Unavailable) -> Scan<u64> {
    dir.readable_length_if_present(name)
        .map_err(read_failed)?
        .ok_or(Failure(missing))
}

fn checked_dir(dir: &ConfinedDir, name: &OsStr, control: &Control<'_>) -> Scan<ConfinedDir> {
    control.check()?;
    dir.open_dir_no_mount(name).map_err(read_failed)
}

fn sum_blobs(
    dir: &ConfinedDir,
    prefix: &str,
    remaining: &mut usize,
    control: &Control<'_>,
) -> Scan<u64> {
    control.check()?;
    let mut stream = dir.entries_preserving_atime().map_err(read_failed)?;
    let mut entries = stream.iter();
    let mut total = 0_u64;
    loop {
        control.check()?;
        let Some(entry) = entries.next() else {
            return Ok(total);
        };
        let entry = entry.map_err(read_failed)?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        *remaining = remaining
            .checked_sub(1)
            .ok_or(Failure(Unavailable::LimitReached))?;
        control.check()?;
        let bytes = if prefix.len() == 4 {
            if !lower_hex(name, 64) || !name.starts_with(prefix.as_bytes()) {
                return Err(Failure(Unavailable::ReadFailed));
            }
            length(dir, OsStr::from_bytes(name), Unavailable::ReadFailed)?
        } else {
            if !lower_hex(name, 2) {
                return Err(Failure(Unavailable::ReadFailed));
            }
            let suffix = std::str::from_utf8(name).map_err(read_failed)?;
            let shard = checked_dir(dir, OsStr::from_bytes(name), control)?;
            sum_blobs(&shard, &format!("{prefix}{suffix}"), remaining, control)?
        };
        total = total
            .checked_add(bytes)
            .ok_or(Failure(Unavailable::LimitReached))?;
    }
}

fn lower_hex(bytes: &[u8], len: usize) -> bool {
    bytes.len() == len
        && bytes
            .iter()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::{Holder, LockKind};
    use nix::{errno::Errno, sys::stat::Mode};
    use std::cell::Cell;
    use std::fs::{self, File, FileTimes, Permissions};
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};

    struct Rig {
        _temp: tempfile::TempDir,
        data: DataDir,
        root: PathBuf,
        workspaces: ConfinedDir,
        blob: PathBuf,
    }

    impl Rig {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("private status fixture");
            let root = temp.path().join("data");
            let data = DataDir::acquire(
                &root,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "test".into(),
                },
            )
            .expect("hold synthetic data directory");
            let workspaces = ConfinedDir::create(&temp.path().join("workspaces"))
                .expect("bind synthetic workspace directory");
            let shard = root.join("blobs/sha256/ab/cd");
            fs::create_dir_all(&shard).expect("create synthetic shard");
            let blob = shard.join(format!("abcd{}", "0".repeat(60)));
            fs::write(&blob, b"blob").expect("write synthetic blob");
            fs::write(root.join("orch.db"), b"database").expect("write synthetic database");
            Self {
                _temp: temp,
                data,
                root,
                workspaces,
                blob,
            }
        }

        fn sizes(&self, entries: usize) -> Sizes {
            collect_sizes(&self.data, entries, &live()).expect("collector was not stopped")
        }
    }

    fn live() -> Control<'static> {
        let now = Instant::now();
        Control {
            deadline: now + Duration::from_secs(60),
            now: &Instant::now,
            stopped: &|| false,
        }
    }

    #[test]
    fn reports_lengths_and_descriptor_space_with_the_supplied_floor() {
        let rig = Rig::new();
        fs::write(rig.root.join("orch.db-wal"), b"wal").expect("write synthetic WAL");
        let second = rig.blob.with_file_name(format!("abcd{}", "1".repeat(60)));
        fs::write(second, b"second").expect("write second blob");
        assert_eq!(
            rig.sizes(4),
            Sizes {
                database_bytes: Ok(8),
                blob_bytes: Ok(10),
                wal_file_bytes: Ok(3),
            }
        );
        let space = collect_space(&rig.data, &rig.workspaces, 12345, 23456, &live())
            .expect("collector ran");
        for (value, floor) in [(space.data, 12345), (space.workspaces, 23456)] {
            let value = value.expect("descriptor capacity available");
            assert!(value.free_bytes > 0);
            assert_eq!(value.floor_bytes, floor);
        }
    }

    #[test]
    fn distinguishes_an_absent_wal_from_an_empty_or_unusable_wal() {
        let rig = Rig::new();
        assert_eq!(rig.sizes(3).wal_file_bytes, Err(Unavailable::Absent));
        let wal = rig.root.join("orch.db-wal");
        File::create(&wal).expect("empty synthetic WAL");
        assert_eq!(rig.sizes(3).wal_file_bytes, Ok(0));
        fs::set_permissions(&wal, Permissions::from_mode(0o0)).expect("mask WAL access");
        assert_eq!(rig.sizes(3).wal_file_bytes, Err(Unavailable::ReadFailed));
        fs::remove_file(&wal).expect("remove own synthetic WAL");
        symlink(rig.root.join("missing-target"), &wal).expect("create synthetic dangling link");
        assert_eq!(rig.sizes(3).wal_file_bytes, Err(Unavailable::ReadFailed));
        fs::remove_file(rig.root.join("orch.db")).expect("remove synthetic database");
        assert_eq!(rig.sizes(3).database_bytes, Err(Unavailable::ReadFailed));
    }

    #[test]
    fn refuses_a_blob_link_and_returns_no_partial_sum() {
        let rig = Rig::new();
        let link = rig.blob.with_file_name(format!("abcd{}", "1".repeat(60)));
        symlink(rig.root.join("orch.db"), link).expect("create synthetic blob link");
        let facts = rig.sizes(20);
        assert_eq!(facts.blob_bytes, Err(Unavailable::ReadFailed));
        assert_eq!(facts.database_bytes, Ok(8));
    }

    #[test]
    fn refuses_an_unreadable_blob_without_returning_zero() {
        let rig = Rig::new();
        fs::set_permissions(&rig.blob, Permissions::from_mode(0o0)).expect("mask blob access");
        assert_eq!(rig.sizes(3).blob_bytes, Err(Unavailable::ReadFailed));
    }

    #[test]
    fn refuses_special_entries_and_shard_links() {
        let rig = Rig::new();
        let fifo = rig.blob.with_file_name(format!("abcd{}", "2".repeat(60)));
        nix::unistd::mkfifo(&fifo, Mode::S_IRUSR).expect("create synthetic FIFO");
        assert_eq!(rig.sizes(4).blob_bytes, Err(Unavailable::ReadFailed));
        fs::remove_file(fifo).expect("remove own FIFO");
        let link = rig.root.join("blobs/sha256/ef");
        symlink(rig.root.join("blobs/sha256/ab"), link).expect("create synthetic shard link");
        assert_eq!(rig.sizes(4).blob_bytes, Err(Unavailable::ReadFailed));
    }

    #[test]
    fn a_space_error_is_distinct_from_a_measured_zero() {
        let rig = Rig::new();
        let facts = space(
            rig.data.root(),
            &rig.workspaces,
            40,
            41,
            &live(),
            |directory| {
                if std::ptr::eq(directory, rig.data.root()) {
                    Err(io::Error::from(Errno::EIO))
                } else {
                    Ok(0)
                }
            },
        )
        .expect("collector ran");
        assert_eq!(facts.data, Err(Unavailable::ReadFailed));
        assert_eq!(
            facts.workspaces,
            Ok(SpaceValue {
                free_bytes: 0,
                floor_bytes: 41
            })
        );
        assert_eq!(
            available_bytes(4096_u64, 3_u64, 7_u64).expect("valid blocks"),
            12288
        );
        assert!(available_bytes(u64::MAX, 2_u64, 2_u64).is_err());
    }

    #[test]
    fn an_entry_limit_or_expiry_discards_the_blob_sum() {
        let rig = Rig::new();
        assert_eq!(rig.sizes(2).blob_bytes, Err(Unavailable::LimitReached));
        let start = Instant::now();
        let deadline = start + Duration::from_secs(1);
        // Four clock checks measure the database and WAL. Expire during the
        // walk, with enough entries to finish if the walk ignored its budget.
        let steps = Cell::new(0);
        let control = Control {
            deadline,
            now: &|| {
                steps.set(steps.get() + 1);
                if steps.get() >= 13 { deadline } else { start }
            },
            stopped: &|| false,
        };
        let facts = collect_sizes(&rig.data, 20, &control).expect("collector ran");
        assert_eq!(facts.database_bytes, Ok(8));
        assert_eq!(facts.blob_bytes, Err(Unavailable::TimedOut));
    }

    #[test]
    fn stop_during_space_sampling_discards_the_group_and_skips_the_next_call() {
        let rig = Rig::new();
        let stopped = Cell::new(false);
        let control = Control {
            stopped: &|| stopped.get(),
            ..live()
        };
        let result = space(
            rig.data.root(),
            &rig.workspaces,
            11,
            12,
            &control,
            |directory| {
                assert!(std::ptr::eq(directory, rig.data.root()));
                stopped.set(true);
                Ok(81)
            },
        );
        assert_eq!(result, Err(Stopped));
    }

    #[test]
    fn collecting_sizes_and_space_preserves_file_and_directory_metadata() {
        let rig = Rig::new();
        let wal = rig.root.join("orch.db-wal");
        let database = rig.root.join("orch.db");
        fs::write(&wal, b"wal").expect("write synthetic WAL");
        let paths = [
            rig.root.clone(),
            rig._temp.path().join("workspaces"),
            rig.root.join("blobs"),
            rig.root.join("blobs/sha256"),
            rig.root.join("blobs/sha256/ab"),
            rig.root.join("blobs/sha256/ab/cd"),
            database.clone(),
            wal.clone(),
            rig.blob.clone(),
        ];
        fn facts(path: &std::path::Path) -> (SystemTime, SystemTime, i64, i64, u64, u64) {
            let m = fs::metadata(path).expect("observe metadata without reading bytes");
            (
                m.accessed().expect("atime"),
                m.modified().expect("mtime"),
                m.ctime(),
                m.ctime_nsec(),
                m.ino(),
                m.len(),
            )
        }
        for path in &paths {
            File::open(path)
                .expect("open own fixture")
                .set_times(
                    FileTimes::new().set_accessed(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
                )
                .expect("set a stale atime so relatime would update on read");
        }
        let before = paths.each_ref().map(|path| facts(path));
        assert_eq!(rig.sizes(3).blob_bytes, Ok(4));
        let space =
            collect_space(&rig.data, &rig.workspaces, 21, 22, &live()).expect("collector ran");
        assert!(space.data.is_ok() && space.workspaces.is_ok());
        assert_eq!(paths.each_ref().map(|path| facts(path)), before);
        assert_eq!(
            fs::read(database).expect("read fixture after checking metadata"),
            b"database"
        );
        assert_eq!(
            fs::read(wal).expect("read fixture after checking metadata"),
            b"wal"
        );
        assert_eq!(
            fs::read(rig.blob).expect("read fixture after checking metadata"),
            b"blob"
        );
    }
}
