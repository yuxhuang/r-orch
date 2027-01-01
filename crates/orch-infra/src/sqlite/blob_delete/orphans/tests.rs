#![cfg(target_os = "linux")]

use super::super::{BlobDeleteOutcome, submit_blob_delete_for_test};
use super::*;
use crate::blob::{BlobAdoption, BlobAdoptionPass, BlobError, BlobReferences, DiskBlobStore};
use crate::data_dir::confined::ConfinedError;
use crate::data_dir::{DataDir, DataDirError, Holder, LockKind};
use crate::sqlite::intents::Intents;
use crate::sqlite::test_support::{self, CommitControl, CommitFault};
use crate::sqlite::{
    BlobRetirement, ConnectionRole, DeletionExclusion, DueJob, Lane, SqliteError, SqliteStorage,
    StorageOptions, Synchronous, VerifyOptions, WriteOutcome, migrations::migrate, open_connection,
    test_data,
};
use orch_core::store::intents::IntentPayload;
use orch_core::store::{self, Principal};
use rusqlite::params;
use std::fs::{self, File};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, SystemTime};

const GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

const DAY_MS: i64 = 86_400_000;
/// The wall clock of day 0, in the milliseconds the storage takes.
const DAY_0_MS: i64 = 1_000_000_000_000;
const PATIENCE: Duration = Duration::from_secs(20);
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
/// The mount the large fixtures share with every other occupant of the host.
const TMPFS_ROOT: &str = "/dev/shm";
/// Free space `Fixture::in_tmpfs` asks of the mount before it trusts it: the
/// walk's observed 23 MiB peak beside the sibling naming walk's own store,
/// doubled for every other occupant. A container's 64 MiB share never
/// qualifies, so the walk runs on disk there instead of failing it.
const TMPFS_MIN_FREE_BYTES: u64 = 128 * 1024 * 1024;

fn written() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000)
}

fn day(n: i64) -> i64 {
    DAY_0_MS + n * DAY_MS
}

fn wall(ms: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(ms as u64)
}

fn set_mtime(path: &Path, time: SystemTime) {
    File::options()
        .write(true)
        .open(path)
        .expect("open invented file")
        .set_modified(time)
        .expect("set synthetic clock");
}

struct Fixture {
    disk: DiskBlobStore,
    data: Arc<DataDir>,
    temp: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let (temp, data) = test_data();
        Self::from_data(temp, data)
    }

    /// `new` in `/dev/shm`: the large adoption walk syncs every object during
    /// publication and adoption, and tmpfs answers those syncs without disk
    /// waits. The mount is shared with the sibling naming walk and every other
    /// occupant, so without provable room for this walk the ordinary disk
    /// fixture is built instead: when the free space cannot be told or is too
    /// small, or when a step refuses because the mount cannot hold the fixture
    /// — the partial fixture is dropped and exactly one disk fixture takes its
    /// place. A refusal for any other reason is the test's own failure and
    /// propagates; building the disk fixture would only hide it.
    fn in_tmpfs() -> Self {
        Self::tmpfs_or_disk(
            Path::new(TMPFS_ROOT),
            tmpfs_free_bytes_at,
            |path| tempfile::tempdir_in(path),
            DataDir::acquire,
            Self::prepare,
            Self::new,
        )
        .expect("set up the tmpfs fixture, or the disk one when the mount cannot hold it")
    }

    /// The tmpfs fixture of `in_tmpfs` under `tmpfs_root`, or one build of
    /// `disk` when the mount cannot hold it. Each fallible step is a parameter
    /// so the fallback branches can be driven without a real full mount. Only
    /// a capacity refusal falls back; an unrelated one is returned.
    fn tmpfs_or_disk(
        tmpfs_root: &Path,
        free: impl FnOnce(&Path) -> Option<u64>,
        tempdir: impl FnOnce(&Path) -> std::io::Result<tempfile::TempDir>,
        acquire: impl FnOnce(&Path, &Holder) -> std::result::Result<DataDir, DataDirError>,
        prepare: impl FnOnce(tempfile::TempDir, DataDir) -> std::result::Result<Self, PrepareError>,
        disk: impl FnOnce() -> Self,
    ) -> std::result::Result<Self, UnrelatedFailure> {
        let tmpfs = || -> std::result::Result<Self, TmpfsRefusal> {
            let room = free(tmpfs_root).ok_or(TmpfsRefusal::Capacity)?;
            if room < TMPFS_MIN_FREE_BYTES {
                return Err(TmpfsRefusal::Capacity);
            }
            let temp = tempdir(tmpfs_root).map_err(|error| {
                if is_tmpfs_unavailable_or_capacity_io(&error) {
                    TmpfsRefusal::Capacity
                } else {
                    TmpfsRefusal::Unrelated(UnrelatedFailure::Tempdir(error))
                }
            })?;
            let data = acquire(&temp.path().join("data"), &tmpfs_holder()).map_err(|error| {
                if is_tmpfs_capacity_acquire(&error) {
                    TmpfsRefusal::Capacity
                } else {
                    TmpfsRefusal::Unrelated(UnrelatedFailure::Acquire(error))
                }
            })?;
            prepare(temp, data).map_err(|error| {
                if is_tmpfs_capacity_prepare(&error) {
                    TmpfsRefusal::Capacity
                } else {
                    TmpfsRefusal::Unrelated(UnrelatedFailure::Prepare(error))
                }
            })
        };
        match tmpfs() {
            Ok(fixture) => Ok(fixture),
            Err(TmpfsRefusal::Capacity) => Ok(disk()),
            Err(TmpfsRefusal::Unrelated(failure)) => Err(failure),
        }
    }

    fn from_data(temp: tempfile::TempDir, data: DataDir) -> Self {
        Self::prepare(temp, data).expect("prepare the synthetic store")
    }

    /// The writer connection, the migrations and the object store of one
    /// fixture, or the step that refused with the refusal itself.
    fn prepare(temp: tempfile::TempDir, data: DataDir) -> std::result::Result<Self, PrepareError> {
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .map_err(PrepareError::Connection)?;
        migrate(&data, &mut conn).map_err(PrepareError::Migration)?;
        drop(conn);
        let disk = DiskBlobStore::open(data.root()).map_err(PrepareError::Store)?;
        Ok(Self {
            disk,
            data: Arc::new(data),
            temp,
        })
    }

    fn path(&self, hash: BlobHash) -> PathBuf {
        let hex = hash.to_string();
        self.temp
            .path()
            .join("data")
            .join("blobs/sha256")
            .join(&hex[..2])
            .join(&hex[2..4])
            .join(hex)
    }

    fn put(&self, bytes: &[u8]) -> BlobHash {
        let hash = self.disk.put(bytes).expect("publish synthetic bytes");
        set_mtime(&self.path(hash), written());
        hash
    }

    fn aged(&self, now: SystemTime) -> Vec<BlobHash> {
        let mut scan = self.disk.scan_orphan_objects(now).expect("start inventory");
        let mut aged = Vec::new();
        while let Some(page) = scan.page() {
            assert_eq!(page.errors, 0, "stable inventory");
            aged.extend(page.aged);
        }
        aged
    }

    fn candidates(&self, aged: Vec<BlobHash>) -> Vec<BlobHash> {
        let conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open synthetic reader connection");
        let tx = conn.unchecked_transaction().expect("start read snapshot");
        finish(RegistrationCheck::new(&tx, aged, None))
    }
}

/// The step of `Fixture::prepare` that refused, with the refusal itself.
#[derive(Debug)]
enum PrepareError {
    Connection(SqliteError),
    Migration(SqliteError),
    Store(BlobError),
}

/// A tmpfs refusal that has nothing to do with the mount's room. Falling
/// back to disk would hide it, so it reaches the test instead.
#[derive(Debug)]
enum UnrelatedFailure {
    Tempdir(std::io::Error),
    Acquire(DataDirError),
    Prepare(PrepareError),
}

/// Why the tmpfs fixture was not built: the mount cannot hold it, or a step
/// refused for its own reason.
#[derive(Debug)]
enum TmpfsRefusal {
    Capacity,
    Unrelated(UnrelatedFailure),
}

/// The errno answers that say the mount cannot hold the fixture once the
/// fixture's own private directory already exists below it: the mount is
/// read-only, full or over quota. A missing or unwritable path below that
/// directory is the fixture's own failure, never the mount's room.
fn is_tmpfs_capacity_io(error: &std::io::Error) -> bool {
    if matches!(
        error.kind(),
        std::io::ErrorKind::ReadOnlyFilesystem
            | std::io::ErrorKind::StorageFull
            | std::io::ErrorKind::QuotaExceeded
    ) {
        return true;
    }
    let Some(errno) = error.raw_os_error().map(nix::errno::Errno::from_raw) else {
        return false;
    };
    matches!(
        errno,
        nix::errno::Errno::EROFS | nix::errno::Errno::ENOSPC | nix::errno::Errno::EDQUOT
    )
}

/// The errno answers at the mount boundary, before the fixture's own
/// directory exists: the mount is absent, not a directory or unwritable, or
/// it cannot hold the fixture.
fn is_tmpfs_unavailable_or_capacity_io(error: &std::io::Error) -> bool {
    if matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
    ) {
        return true;
    }
    if let Some(errno) = error.raw_os_error().map(nix::errno::Errno::from_raw)
        && matches!(
            errno,
            nix::errno::Errno::ENOENT
                | nix::errno::Errno::ENOTDIR
                | nix::errno::Errno::EACCES
                | nix::errno::Errno::EPERM
        )
    {
        return true;
    }
    is_tmpfs_capacity_io(error)
}

/// `acquire` answers capacity only through its I/O channel: a held dir, a
/// permission or a filesystem verdict is the test's own failure.
fn is_tmpfs_capacity_acquire(error: &DataDirError) -> bool {
    match error {
        DataDirError::Io(error) | DataDirError::Confined(ConfinedError::Io(error)) => {
            is_tmpfs_capacity_io(error)
        }
        _ => false,
    }
}

/// `prepare` answers capacity through the disk floor, an I/O refusal of the
/// mount, `SQLITE_FULL`, or a WAL index that cannot grow.
fn is_tmpfs_capacity_prepare(error: &PrepareError) -> bool {
    let sqlite_capacity = |error: &SqliteError| match error {
        SqliteError::DiskFloor { .. } => true,
        SqliteError::Io(error) | SqliteError::Confined(ConfinedError::Io(error)) => {
            is_tmpfs_capacity_io(error)
        }
        SqliteError::Sql(rusqlite::Error::SqliteFailure(failure, _)) => {
            failure.code == rusqlite::ErrorCode::DiskFull
                || failure.extended_code == rusqlite::ffi::SQLITE_IOERR_SHMSIZE
        }
        _ => false,
    };
    match error {
        PrepareError::Connection(error) | PrepareError::Migration(error) => sqlite_capacity(error),
        PrepareError::Store(BlobError::Io(error))
        | PrepareError::Store(BlobError::Confined(ConfinedError::Io(error))) => {
            is_tmpfs_capacity_io(error)
        }
        PrepareError::Store(_) => false,
    }
}

/// The synthetic holder a tmpfs fixture locks its store with.
fn tmpfs_holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// Free bytes an unprivileged writer can still allocate under `root`, or
/// `None` when the mount cannot be queried.
fn tmpfs_free_bytes_at(root: &Path) -> Option<u64> {
    let stat = nix::sys::statvfs::statvfs(root).ok()?;
    // nix reports block counts as u64 on Linux, the only supported target.
    let available: u64 = stat.blocks_available();
    available.checked_mul(stat.fragment_size())
}

fn finish(mut check: RegistrationCheck<'_, '_>) -> Vec<BlobHash> {
    loop {
        if let Some(candidates) = check.step().expect("compare registration page") {
            return candidates;
        }
    }
}

#[test]
fn tmpfs_falls_back_to_disk_when_its_free_space_cannot_be_told() {
    let private = tempfile::tempdir().expect("invented private root");
    let mut tempdir_calls = 0;
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        private.path(),
        |_| None,
        |path| {
            tempdir_calls += 1;
            assert!(
                path.starts_with(private.path()),
                "the fixture root is the invented mount"
            );
            panic!("no fixture directory without a space answer");
        },
        |_, _| panic!("no data dir without a space answer"),
        |_, _| panic!("no store without a space answer"),
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a mount that cannot be queried is a capacity answer, not a failure");
    assert_eq!(
        tempdir_calls, 0,
        "no partial fixture without a space answer"
    );
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(private.path()));
}

#[test]
fn tmpfs_falls_back_to_disk_without_room_for_the_walk_beside_its_sibling() {
    let private = tempfile::tempdir().expect("invented private root");
    let mut tempdir_calls = 0;
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        private.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES - 1),
        |path| {
            tempdir_calls += 1;
            assert!(
                path.starts_with(private.path()),
                "the fixture root is the invented mount"
            );
            panic!("no fixture directory without the room");
        },
        |_, _| panic!("no data dir without the room"),
        |_, _| panic!("no store without the room"),
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a mount without the room is a capacity answer, not a failure");
    assert_eq!(tempdir_calls, 0, "no partial fixture without the room");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(private.path()));
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_mount_reports_no_free_space() {
    let private = tempfile::tempdir().expect("invented private root");
    let mut tempdir_calls = 0;
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        private.path(),
        |_| Some(0),
        |path| {
            tempdir_calls += 1;
            assert!(
                path.starts_with(private.path()),
                "the fixture root is the invented mount"
            );
            panic!("no fixture directory on a full mount");
        },
        |_, _| panic!("no data dir on a full mount"),
        |_, _| panic!("no store on a full mount"),
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a full mount is a capacity answer, not a failure");
    assert_eq!(tempdir_calls, 0, "no partial fixture on a full mount");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(private.path()));
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_mount_is_absent() {
    let private = tempfile::tempdir().expect("invented private root");
    let absent = private.path().join("gone");
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        &absent,
        tmpfs_free_bytes_at,
        |path| {
            assert!(
                path.starts_with(&absent),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("an absent mount is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(&absent));
}

#[test]
fn tmpfs_free_bytes_at_reports_an_absent_mount_as_unknown() {
    let private = tempfile::tempdir().expect("invented private root");
    assert_eq!(tmpfs_free_bytes_at(&private.path().join("gone")), None);
}

#[test]
fn tmpfs_free_bytes_at_answers_a_writable_directory() {
    let private = tempfile::tempdir().expect("invented private root");
    assert!(tmpfs_free_bytes_at(private.path()).expect("a real directory answers") > 0);
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_tempdir_cannot_be_created() {
    let private = tempfile::tempdir().expect("invented private root");
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        private.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(private.path()),
                "the fixture root is the invented mount"
            );
            Err(nix::errno::Errno::ENOSPC.into())
        },
        |_, _| panic!("no data dir without a fixture directory"),
        |_, _| panic!("no store without a fixture directory"),
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a full mount is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(private.path()));
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_tempdir_finds_the_mount_gone() {
    let private = tempfile::tempdir().expect("invented private root");
    let absent = private.path().join("gone");
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        &absent,
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(&absent),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("an absent mount is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(&absent));
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_data_dir_cannot_be_locked() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            let temp = tempfile::tempdir_in(path)?;
            partial = Some(temp.path().to_path_buf());
            Ok(temp)
        },
        |_, _| Err(DataDirError::Io(nix::errno::Errno::ENOSPC.into())),
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a full mount is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(mount.path()));
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_store_cannot_be_prepared() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        |temp, _data| {
            partial = Some(temp.path().to_path_buf());
            Err(PrepareError::Store(BlobError::Io(
                nix::errno::Errno::ENOSPC.into(),
            )))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a full mount is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(mount.path()));
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_connection_finds_no_room() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        |temp, _data| {
            partial = Some(temp.path().to_path_buf());
            Err(PrepareError::Connection(SqliteError::DiskFloor {
                available: 0,
                required: TMPFS_MIN_FREE_BYTES,
            }))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("the disk floor is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(mount.path()));
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_falls_back_to_disk_when_sqlite_reports_a_full_filesystem() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        |_temp, _data| {
            Err(PrepareError::Migration(SqliteError::Sql(
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                    None,
                ),
            )))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("SQLITE_FULL is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(mount.path()));
}

#[test]
fn tmpfs_falls_back_to_disk_when_the_wal_index_cannot_grow() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        |_temp, _data| {
            Err(PrepareError::Connection(SqliteError::Sql(
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_SHMSIZE),
                    None,
                ),
            )))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a WAL index that cannot grow is a capacity answer, not a failure");
    assert_eq!(disk_builds, 1, "exactly one disk fixture is built");
    assert!(!f.temp.path().starts_with(mount.path()));
}

#[test]
fn tmpfs_propagates_an_unrelated_tempdir_error() {
    let private = tempfile::tempdir().expect("invented private root");
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        private.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(private.path()),
                "the fixture root is the invented mount"
            );
            Err(std::io::Error::other("invented tempdir refusal"))
        },
        |_, _| panic!("no data dir without a fixture directory"),
        |_, _| panic!("no store without a fixture directory"),
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("an unrelated refusal must not fall back to disk");
    assert!(
        matches!(
            failure,
            UnrelatedFailure::Tempdir(ref error)
                if error.to_string().contains("invented tempdir refusal")
        ),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
}

#[test]
fn tmpfs_propagates_an_unrelated_acquire_error() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            let temp = tempfile::tempdir_in(path)?;
            partial = Some(temp.path().to_path_buf());
            Ok(temp)
        },
        |_, _| Err(DataDirError::Held("another synthetic holder".into())),
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("a held data dir must not fall back to disk");
    assert!(
        matches!(failure, UnrelatedFailure::Acquire(DataDirError::Held(_))),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_propagates_an_unrelated_prepare_error() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        |temp, _data| {
            partial = Some(temp.path().to_path_buf());
            Err(PrepareError::Migration(SqliteError::Migration(
                "invented migration refusal".into(),
            )))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("a migration refusal must not fall back to disk");
    assert!(
        matches!(
            failure,
            UnrelatedFailure::Prepare(PrepareError::Migration(_))
        ),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_propagates_an_unrelated_sqlite_error() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            let temp = tempfile::tempdir_in(path)?;
            partial = Some(temp.path().to_path_buf());
            Ok(temp)
        },
        DataDir::acquire,
        |_temp, _data| {
            Err(PrepareError::Connection(SqliteError::Sql(
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_SEEK),
                    None,
                ),
            )))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("an unrelated SQLite refusal must not fall back to disk");
    assert!(
        matches!(
            failure,
            UnrelatedFailure::Prepare(PrepareError::Connection(SqliteError::Sql(
                rusqlite::Error::SqliteFailure(ref inner, _)
            ))) if inner.extended_code == rusqlite::ffi::SQLITE_IOERR_SEEK
        ),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_propagates_a_nested_missing_error() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            let temp = tempfile::tempdir_in(path)?;
            partial = Some(temp.path().to_path_buf());
            Ok(temp)
        },
        |_, _| {
            Err(DataDirError::Confined(ConfinedError::Io(
                nix::errno::Errno::ENOENT.into(),
            )))
        },
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("a nested missing path must not fall back to disk");
    assert!(
        matches!(
            failure,
            UnrelatedFailure::Acquire(DataDirError::Confined(ConfinedError::Io(
                ref error
            ))) if error.kind() == std::io::ErrorKind::NotFound
        ),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_propagates_a_nested_permission_error() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            let temp = tempfile::tempdir_in(path)?;
            partial = Some(temp.path().to_path_buf());
            Ok(temp)
        },
        DataDir::acquire,
        |_temp, _data| {
            Err(PrepareError::Connection(SqliteError::Io(
                nix::errno::Errno::EACCES.into(),
            )))
        },
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("a nested permission refusal must not fall back to disk");
    assert!(
        matches!(
            failure,
            UnrelatedFailure::Prepare(PrepareError::Connection(SqliteError::Io(
                ref error
            ))) if error.kind() == std::io::ErrorKind::PermissionDenied
        ),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_propagates_a_refusal_from_the_real_store_setup() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut partial = None;
    let mut disk_builds = 0;
    let failure = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            let temp = tempfile::tempdir_in(path)?;
            partial = Some(temp.path().to_path_buf());
            Ok(temp)
        },
        |path, holder| {
            let data = DataDir::acquire(path, holder)?;
            // A store tree somebody replaced with a link is not a capacity
            // answer: the real setup must refuse it, and the refusal must
            // reach the test instead of a disk fixture. acquire made the real
            // tree, so the swap removes it first.
            fs::remove_dir_all(path.join("blobs")).expect("clear the acquired store tree");
            symlink("/invented/target", path.join("blobs")).expect("plant the sabotage link");
            Ok(data)
        },
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .err()
    .expect("a sabotaged store tree must not fall back to disk");
    assert!(
        matches!(
            failure,
            UnrelatedFailure::Prepare(PrepareError::Store(BlobError::Confined(
                ConfinedError::Symlink(_)
            )))
        ),
        "{failure:?}"
    );
    assert_eq!(disk_builds, 0, "no disk fixture hides the refusal");
    assert!(
        !partial.expect("the tmpfs tempdir was created").exists(),
        "the partial fixture is discarded"
    );
}

#[test]
fn tmpfs_builds_the_fixture_with_headroom() {
    let mount = tempfile::tempdir().expect("invented tmpfs mount");
    let mut disk_builds = 0;
    let f = Fixture::tmpfs_or_disk(
        mount.path(),
        |_| Some(TMPFS_MIN_FREE_BYTES),
        |path| {
            assert!(
                path.starts_with(mount.path()),
                "the fixture root is the invented mount"
            );
            tempfile::tempdir_in(path)
        },
        DataDir::acquire,
        Fixture::prepare,
        || {
            disk_builds += 1;
            Fixture::new()
        },
    )
    .expect("a mount with headroom holds the fixture");
    assert_eq!(disk_builds, 0, "no disk fixture is built");
    assert!(f.temp.path().starts_with(mount.path()));
}

#[test]
fn grace_boundary_and_future_clock_keep_recent_objects() {
    let f = Fixture::new();
    let hash = f.put(b"published but never registered");
    for now in [
        written() - Duration::from_secs(1),
        written() + GRACE - Duration::from_nanos(1),
    ] {
        assert!(f.candidates(f.aged(now)).is_empty());
        assert!(f.path(hash).is_file());
    }
    assert_eq!(f.candidates(f.aged(written() + GRACE)), [hash]);
    assert_eq!(
        f.disk.get(&hash).expect("object is retained"),
        b"published but never registered"
    );
}

#[test]
fn ignores_wrong_shards_links_special_names_and_keeps_advancing() {
    let f = Fixture::new();
    let hash = f.put(b"correct shard");
    let root = f.path(hash);
    let shard = root.parent().expect("object shard");
    for i in 0..259 {
        fs::write(shard.join(format!("unrelated-{i}")), b"other").expect("create ignored entry");
    }
    let other = "f".repeat(64);
    fs::write(shard.join(&other), b"wrong shard").expect("create mismatched object name");
    File::set_modified(&File::open(shard.join(&other)).expect("open"), written()).expect("age");
    let held_hash = f.put(b"linked object");
    let held_path = f.path(held_hash);
    fs::hard_link(&held_path, f.temp.path().join("alias")).expect("create second link");
    let link = format!("{}{}", &hash.to_string()[..4], "f".repeat(60));
    symlink(&root, shard.join(&link)).expect("create canonical symlink name");
    let mut scan = f
        .disk
        .scan_orphan_objects(written() + GRACE)
        .expect("start inventory");
    let mut observed = Vec::new();
    let mut pages = 0;
    let (mut unknown, mut errors) = (0, 0);
    while let Some(page) = scan.page() {
        observed.extend(page.aged);
        unknown += page.unknown;
        errors += page.errors;
        pages += 1;
    }
    assert_eq!(
        (unknown, errors),
        (2, 0),
        "the hard-linked object and the symlink are counted"
    );
    assert!(pages >= 3, "ignored entries consume the listing budget");
    assert_eq!(
        observed,
        [hash],
        "only the canonical single-link object is eligible"
    );
    assert!(held_path.is_file());
    assert!(
        fs::symlink_metadata(shard.join(link))
            .expect("link was retained")
            .is_symlink()
    );
}

#[test]
fn a_late_cross_project_registration_makes_the_previous_snapshot_stale() {
    let f = Fixture::new();
    let bytes = b"one hash shared across projects";
    let hash = f.put(bytes);
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open synthetic writer");
    let seed = writer
        .unchecked_transaction()
        .expect("start synthetic seed");
    for n in 0..PROJECT_STEPS {
        seed.execute(
            "INSERT INTO blobs(project_id,sha256,size,storage_location,created_at) VALUES (?1,?2,1,'disk',0)",
            params![format!("seed-{n}"), format!("{n:064x}")],
        ).expect("seed unrelated registrations");
    }
    seed.commit().expect("commit seed rows");
    let reader = open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open synthetic reader");
    let snapshot = reader.unchecked_transaction().expect("start snapshot");
    let mut check = RegistrationCheck::new(&snapshot, f.aged(written() + GRACE), None);
    assert!(check.step().expect("compare first page").is_none());

    let registration = writer.unchecked_transaction().expect("start registration");
    BlobReferences::register_published(
        &registration,
        "zz-another-project",
        &hash,
        bytes.len() as i64,
        0,
    )
    .expect("register the observed file in a different project");
    registration.commit().expect("settle registration");
    assert_eq!(
        finish(check),
        [hash],
        "old snapshot has no future removal authority"
    );
    drop(snapshot);

    assert!(f.candidates(f.aged(written() + GRACE)).is_empty());
    assert_eq!(
        f.disk.get(&hash).expect("re-registered bytes survive"),
        bytes
    );
}

#[test]
fn rollback_of_publication_registration_preserves_candidate_and_bytes() {
    let f = Fixture::new();
    let bytes = b"orphaned by rollback";
    let hash = f.put(bytes);
    let conn = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open synthetic writer");
    let attempted = conn.unchecked_transaction().expect("start registration");
    BlobReferences::register_published(&attempted, "rolled-back", &hash, bytes.len() as i64, 0)
        .expect("write registration before rollback");
    let visible: i64 = attempted
        .query_row(
            "SELECT count(*) FROM blobs WHERE project_id=?1 AND sha256=?2",
            params!["rolled-back", hash.to_string()],
            |row| row.get(0),
        )
        .expect("count uncommitted registration");
    assert_eq!(visible, 1);
    attempted.rollback().expect("roll back registration");
    assert_eq!(f.candidates(f.aged(written() + GRACE)), [hash]);
    assert_eq!(
        f.disk
            .get(&hash)
            .expect("rolled-back publication remains readable"),
        bytes
    );
}

#[test]
fn layout_and_registration_errors_do_not_produce_candidates() {
    let f = Fixture::new();
    let hash = f.put(b"still present after failed comparison");
    let invalid = rusqlite::Connection::open_in_memory().expect("empty synthetic database");
    let tx = invalid
        .unchecked_transaction()
        .expect("start snapshot without blobs table");
    assert!(
        RegistrationCheck::new(&tx, vec![hash], None)
            .step()
            .is_err()
    );

    let root = f.temp.path().join("data").join("blobs/sha256");
    let moved = f.temp.path().join("data").join("blobs/moved");
    fs::rename(&root, &moved).expect("move synthetic object directory");
    fs::create_dir(&root).expect("replace synthetic object directory");
    assert!(f.disk.scan_orphan_objects(written() + GRACE).is_err());
    let hex = hash.to_string();
    assert_eq!(
        fs::read(moved.join(&hex[..2]).join(&hex[2..4]).join(hex)).expect("read retained object"),
        b"still present after failed comparison"
    );
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

/// A storage over the invented data directory of `files`.
struct Rig {
    files: Fixture,
    storage: SqliteStorage,
    commit: CommitControl,
}

/// What the steps of one adoption pass added up to.
#[derive(Debug, Default, PartialEq, Eq)]
struct Tally {
    pages: usize,
    candidates: usize,
    registered: usize,
    recent: usize,
    unknown: usize,
    missing: usize,
    errors: usize,
    partial: bool,
    outcomes: Vec<BlobAdoptionOutcome>,
}

impl Tally {
    fn count(&self, outcome: BlobAdoptionOutcome) -> usize {
        self.outcomes.iter().filter(|o| **o == outcome).count()
    }
}

impl Rig {
    fn new() -> Self {
        Self::over(Fixture::new())
    }

    fn over(files: Fixture) -> Self {
        let (storage, commit) = Self::open(&files);
        Self {
            files,
            storage,
            commit,
        }
    }

    fn open(files: &Fixture) -> (SqliteStorage, CommitControl) {
        // A busy test host must not decide whether a read is admitted.
        let options = StorageOptions {
            unbounded_read_admission: true,
            ..StorageOptions::default()
        };
        test_support::open(files.data.clone(), options).expect("open invented storage")
    }

    async fn reopen(&mut self) {
        self.storage.close().await.expect("close invented storage");
        (self.storage, self.commit) = Self::open(&self.files);
    }

    /// One committed unit of the test's own, as a publisher or a consumer would make it.
    fn write(&self, work: impl FnOnce(&Transaction<'_>) -> Result<()> + Send + 'static) {
        self.storage
            .blob_maintenance_writer()
            .submit(Lane::Maintenance, None, work)
            .expect("admit fixture write")
            .wait()
            .expect("commit fixture write");
    }

    fn register(&self, project: &'static str, hash: BlobHash) {
        let size = fs::metadata(self.files.path(hash))
            .expect("registered object")
            .len() as i64;
        self.write(move |tx| {
            BlobReferences::register_published(tx, project, &hash, size, 0)
                .expect("register as a publisher does");
            Ok(())
        });
    }

    /// The registrations of `hash` with their marks.
    fn rows(&self, hash: BlobHash) -> Vec<(String, Option<i64>)> {
        let conn = open_connection(
            &self.files.data,
            ConnectionRole::Reader,
            Synchronous::Normal,
        )
        .expect("open synthetic reader");
        conn.prepare(
            "SELECT project_id,unreferenced_since FROM blobs WHERE sha256=?1 ORDER BY project_id",
        )
        .expect("prepare registration read")
        .query_map([hash.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
        .expect("read registrations")
        .collect::<rusqlite::Result<_>>()
        .expect("registration rows")
    }

    fn pending_deletes(&self) -> Vec<(String, u64)> {
        let conn = open_connection(
            &self.files.data,
            ConnectionRole::Reader,
            Synchronous::Normal,
        )
        .expect("open synthetic reader");
        conn.prepare(
            "SELECT project_id,id FROM intents WHERE done_at IS NULL AND kind='blob.delete'
             ORDER BY project_id,id",
        )
        .expect("prepare intent read")
        .query_map([], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64)))
        .expect("read intents")
        .collect::<rusqlite::Result<_>>()
        .expect("intent rows")
    }

    async fn step(&self, pass: &mut BlobAdoptionPass, now: i64) -> store::Result<BlobAdoption> {
        self.storage.adopt_blob_step(owner("p"), pass, now).await
    }

    /// Steps `pass` to the end of its listing.
    async fn finish(&self, pass: &mut BlobAdoptionPass, now: i64) -> Tally {
        let mut tally = Tally::default();
        for _ in 0..2000 {
            match self.step(pass, now).await.expect("adoption step") {
                BlobAdoption::Page {
                    candidates,
                    registered,
                    recent,
                    unknown,
                    missing,
                    errors,
                } => {
                    tally.pages += 1;
                    tally.candidates += candidates;
                    tally.registered += registered;
                    tally.recent += recent;
                    tally.unknown += unknown;
                    tally.missing += missing;
                    tally.errors += errors;
                }
                BlobAdoption::Checking => tokio::task::yield_now().await,
                BlobAdoption::Object(outcome) => tally.outcomes.push(outcome),
                BlobAdoption::Complete { partial } => {
                    tally.partial = partial;
                    return tally;
                }
            }
        }
        panic!("the invented listing did not end");
    }

    async fn adopt_all(&self, now: i64) -> Tally {
        self.finish(&mut BlobAdoptionPass::default(), now).await
    }

    /// A pass whose first page found exactly one candidate.
    async fn listed(&self, now: i64) -> BlobAdoptionPass {
        let mut pass = BlobAdoptionPass::default();
        for _ in 0..16 {
            match self.step(&mut pass, now).await.expect("listing step") {
                BlobAdoption::Page { candidates: 0, .. } | BlobAdoption::Checking => {}
                BlobAdoption::Page { candidates: 1, .. } => return pass,
                other => panic!("unexpected listing answer: {other:?}"),
            }
        }
        panic!("the listing did not find the object");
    }

    async fn object(&self, pass: &mut BlobAdoptionPass, now: i64) -> BlobAdoptionOutcome {
        loop {
            match self.step(pass, now).await.expect("candidate step") {
                BlobAdoption::Object(outcome) => return outcome,
                BlobAdoption::Page { .. } | BlobAdoption::Checking => {
                    tokio::task::yield_now().await
                }
                other => panic!("unexpected candidate answer: {other:?}"),
            }
        }
    }

    async fn retire_page(
        &self,
        project: &str,
        now: i64,
        cursor: Option<&str>,
    ) -> store::Result<BlobRetirement> {
        loop {
            let page = self
                .storage
                .retire_blob_page(
                    owner(project),
                    DeletionExclusion::default(),
                    cursor.map(str::to_owned),
                    now,
                )
                .await?;
            if page != BlobRetirement::Checking {
                return Ok(page);
            }
            tokio::task::yield_now().await;
        }
    }

    async fn ready_to_adopt(&self, now: i64) -> BlobAdoptionPass {
        self.ready_adoption_window(now, 1).await
    }

    async fn ready_adoption_window(&self, now: i64, count: usize) -> BlobAdoptionPass {
        let mut pass = BlobAdoptionPass::default();
        self.observe_adoption_window(&mut pass, now, count).await;
        pass
    }

    async fn observe_adoption_window(&self, pass: &mut BlobAdoptionPass, now: i64, count: usize) {
        while !pass.ended {
            assert!(matches!(
                self.step(pass, now).await.expect("finish the listing"),
                BlobAdoption::Page { .. } | BlobAdoption::Checking
            ));
        }
        assert_eq!(pass.candidates.len(), count);
        assert_eq!(
            self.step(pass, now).await.expect("start the naming walk"),
            BlobAdoption::Checking
        );
        self.storage.finish_adoption_observation_for_test().await;
    }

    /// Follow the opaque cursor while keeping the time fixed for the whole round.
    async fn retire(&self, project: &str, now: i64) -> usize {
        let mut cursor = None;
        let mut total = 0;
        loop {
            match self
                .retire_page(project, now, cursor.as_deref())
                .await
                .expect("retirement")
            {
                BlobRetirement::Page { retired, next } => {
                    total += retired;
                    if next.is_none() {
                        return total;
                    }
                    cursor = next;
                }
                other => panic!("unexpected retirement: {other:?}"),
            }
        }
    }

    fn perform_one(&self, project: &str, intent: u64, now: i64) -> BlobDeleteOutcome {
        submit_blob_delete_for_test(
            self.storage.blob_maintenance_writer(),
            Arc::new(DiskBlobStore::open(self.files.data.root()).expect("open the invented store")),
            DeletionExclusion::default(),
            owner(project),
            intent,
            now,
        )
        .expect("submit deletion")
        .wait()
        .expect("deletion outcome")
    }

    fn perform(&self, now: i64) -> Vec<BlobDeleteOutcome> {
        self.pending_deletes()
            .into_iter()
            .map(|(project, intent)| self.perform_one(&project, intent, now))
            .collect()
    }

    /// The daily pass of one project: adoption to the end, then retirement, then the intents.
    async fn daily(&self, now: i64) -> Tally {
        let tally = self.adopt_all(now).await;
        self.retire("p", now).await;
        self.perform(now);
        tally
    }

    fn whole(&self, hash: BlobHash) -> bool {
        self.files.disk.get(&hash).is_ok()
    }

    fn gone(&self, hash: BlobHash) -> bool {
        !self.files.path(hash).exists()
    }
}

#[tokio::test]
async fn orphan_final_recheck_rejects_stale_candidate() {
    let now = day(10);
    for case in [
        "registered elsewhere",
        "named without a row",
        "pending deletion",
        "object tree replaced",
        "corrupt bytes",
        "gone",
        "large naming store",
        "too many pending intents",
        "exactly the pending bound",
    ] {
        let f = Rig::new();
        let bytes = format!("listed before the change: {case}").into_bytes();
        let hash = f.files.put(&bytes);
        let path = f.files.path(hash);
        let text = hash.to_string();
        let mut pass = f.listed(now).await;
        let mut kept = path.clone();
        let mut left = Some(bytes.clone());
        let mut registrations = Vec::new();
        let expected = match case {
            "registered elsewhere" => {
                f.register("other", hash);
                registrations.push(("other".to_owned(), None));
                BlobAdoptionOutcome::Registered
            }
            "named without a row" => {
                f.write(move |tx| {
                    tx.execute(
                        "INSERT INTO task_attachments(project_id,task_id,name,sha256)
                         VALUES('other','t','a',?1)",
                        [text],
                    )?;
                    Ok(())
                });
                BlobAdoptionOutcome::Named
            }
            "pending deletion" => {
                f.write(move |tx| {
                    Intents::new(tx, &owner("other"))
                        .add_intent(&IntentPayload::BlobDelete { hash: text }, 1)?;
                    Ok(())
                });
                BlobAdoptionOutcome::Pending
            }
            "object tree replaced" => {
                let blobs = f.files.temp.path().join("data/blobs");
                fs::rename(blobs.join("sha256"), blobs.join("moved")).expect("move the tree");
                fs::create_dir(blobs.join("sha256")).expect("another tree");
                let hex = hash.to_string();
                kept = blobs
                    .join("moved")
                    .join(&hex[..2])
                    .join(&hex[2..4])
                    .join(hex);
                BlobAdoptionOutcome::Deferred
            }
            "corrupt bytes" => {
                fs::write(&path, b"other bytes under the name").expect("damage the object");
                left = Some(b"other bytes under the name".to_vec());
                BlobAdoptionOutcome::Corrupt
            }
            "gone" => {
                fs::remove_file(&path).expect("remove the invented object");
                left = None;
                BlobAdoptionOutcome::Missing
            }
            "large naming store" => {
                f.write(|tx| {
                    tx.execute(
                        "INSERT INTO blobs
                         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100001)
                         SELECT 'filler', printf('%064x', i), 1, 'disk', 0, NULL FROM n",
                        [],
                    )?;
                    Ok(())
                });
                registrations.push(("p".to_owned(), None));
                BlobAdoptionOutcome::Adopted
            }
            _ => {
                let rows = PENDING_ROWS + i64::from(case == "too many pending intents");
                f.write(move |tx| {
                    tx.execute(
                        "INSERT INTO intents(project_id,id,kind,payload,created_at)
                         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                         SELECT 'other', i, 'file.delete', '{}', 0 FROM n",
                        [rows],
                    )?;
                    Ok(())
                });
                if rows > PENDING_ROWS {
                    BlobAdoptionOutcome::Deferred
                } else {
                    registrations.push(("p".to_owned(), None));
                    BlobAdoptionOutcome::Adopted
                }
            }
        };
        assert_eq!(f.object(&mut pass, now).await, expected, "{case}");
        assert_eq!(f.rows(hash), registrations, "{case}");
        assert_eq!(fs::read(&kept).ok(), left, "{case}");
        f.storage.close().await.expect("close invented storage");
    }

    // A name added after the observation is covered by the writer's live lookup.
    let f = Rig::new();
    let hash = f.files.put(b"named after the complete walk");
    let mut pass = f.ready_to_adopt(now).await;
    f.register("other", hash);
    assert_eq!(
        f.object(&mut pass, now).await,
        BlobAdoptionOutcome::Registered
    );
    assert_eq!(f.rows(hash), [("other".to_owned(), None)]);
    assert!(f.whole(hash));

    // The acting turn must also refuse a candidate in an unfinished observation.
    let hash = f.files.put(b"candidate in an unfinished walk");
    let writer = f.storage.blob_maintenance_writer();
    let ends = writer
        .begin_blob_names(None)
        .expect("submit naming start")
        .wait()
        .expect("sample naming ends")
        .expect("naming ends below the ceiling");
    let check = names::Check::new(ends, Arc::new(vec![names::Candidate { id: 1, hash }]))
        .expect("allocate the naming window");
    assert_eq!(
        adopt(
            writer,
            Arc::new(DiskBlobStore::open(f.files.data.root()).expect("open the invented store")),
            owner("p"),
            hash,
            now,
            Arc::new(check)
        )
        .expect("the writer checks coverage"),
        AdoptionTurn::Object(BlobAdoptionOutcome::Deferred)
    );
    assert!(f.rows(hash).is_empty());
    assert!(f.whole(hash));
    f.storage.close().await.expect("close invented storage");

    // After retirement, a registration in either project keeps the file.
    for project in ["p", "other"] {
        let f = Rig::new();
        let hash = f.files.put(b"named again after its retirement");
        assert_eq!(
            f.adopt_all(now).await.count(BlobAdoptionOutcome::Adopted),
            1
        );
        assert_eq!(f.retire("p", now).await, 0);
        assert_eq!(f.retire("p", now + 7 * DAY_MS).await, 1);
        f.register(project, hash);
        assert_eq!(
            f.perform(now + 7 * DAY_MS),
            [BlobDeleteOutcome::Retained],
            "{project}"
        );
        assert!(f.whole(hash), "{project}");
        f.storage.close().await.expect("close invented storage");
    }
}

#[tokio::test]
async fn adoption_checks_its_candidates_once() {
    let f = Rig::over(Fixture::in_tmpfs());
    let now = day(10);
    let count = names::WINDOW + 1;
    let hashes: Vec<_> = (0..count)
        .map(|n| f.files.put(format!("invented candidate {n}").as_bytes()))
        .collect();
    let named = hashes[0];
    f.write(move |tx| {
        tx.execute(
            "INSERT INTO task_attachments(project_id,task_id,name,sha256)
             VALUES('other','t','named',?1)",
            [named.to_string()],
        )?;
        Ok(())
    });
    let mut pass = BlobAdoptionPass::default();
    let mut adopted = 0;
    let mut reported_named = 0;
    for window_size in [names::WINDOW, 1] {
        while pass.candidates.len() < names::WINDOW && !pass.ended {
            assert!(matches!(
                f.step(&mut pass, now).await.expect("list registrations"),
                BlobAdoption::Page { .. } | BlobAdoption::Checking
            ));
        }
        assert_eq!(pass.candidates.len().min(names::WINDOW), window_size);
        assert_eq!(
            f.step(&mut pass, now).await.expect("start one window"),
            BlobAdoption::Checking
        );
        f.storage.finish_adoption_observation_for_test().await;
        for settled in 1..=window_size {
            match f
                .step(&mut pass, now)
                .await
                .expect("act on the completed window")
            {
                BlobAdoption::Object(BlobAdoptionOutcome::Adopted) => adopted += 1,
                BlobAdoption::Object(BlobAdoptionOutcome::Named) => reported_named += 1,
                other => panic!("the window should act without another walk: {other:?}"),
            }
            // Copy settled WAL frames so this fixture fits in a container's /dev/shm.
            if settled.is_multiple_of(512) {
                f.storage
                    .checkpoint()
                    .await
                    .expect("checkpoint the synthetic adoption log");
            }
        }
    }
    assert_eq!(
        f.step(&mut pass, now).await.expect("end the adoption pass"),
        BlobAdoption::Complete { partial: false }
    );
    assert_eq!((adopted, reported_named), (count - 1, 1));
    assert!(f.rows(named).is_empty());
    assert!(hashes.iter().all(|&hash| f.whole(hash)));
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn adoption_reobserves_the_unfinished_window_after_a_foreign_commit() {
    let f = Rig::new();
    let now = day(10);
    let hashes = [b"first".as_slice(), b"second", b"third"].map(|bytes| f.files.put(bytes));
    let mut pass = f.ready_adoption_window(now, hashes.len()).await;
    let (window, _) = pass.window.as_ref().expect("the hashes are in one window");
    let [first, second, third] = window.as_slice() else {
        panic!("expected three candidates in listing order");
    };
    let [first, second, third] = [*first, *second, *third];
    assert_eq!(
        f.step(&mut pass, now).await.expect("adopt the first hash"),
        BlobAdoption::Object(BlobAdoptionOutcome::Adopted)
    );

    let foreign = open_connection(&f.files.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open a foreign connection to the invented database");
    foreign
        .execute(
            "INSERT INTO task_attachments(project_id,task_id,name,sha256)
             VALUES('other','t','named',?1)",
            [second.to_string()],
        )
        .expect("commit a name after the observation");
    assert_eq!(
        f.step(&mut pass, now)
            .await
            .expect("refuse stale observation"),
        BlobAdoption::Checking
    );
    assert_eq!(f.rows(first), [("p".to_owned(), None)]);
    assert!(f.rows(second).is_empty());
    assert!(f.rows(third).is_empty());
    assert!(hashes.iter().all(|&hash| f.whole(hash)));
    assert!(f.pending_deletes().is_empty());

    assert_eq!(
        f.step(&mut pass, now)
            .await
            .expect("start a fresh observation"),
        BlobAdoption::Checking
    );
    f.storage.finish_adoption_observation_for_test().await;
    assert_eq!(
        f.step(&mut pass, now)
            .await
            .expect("recheck the newly named hash"),
        BlobAdoption::Object(BlobAdoptionOutcome::Named)
    );
    assert_eq!(
        f.step(&mut pass, now).await.expect("adopt the later hash"),
        BlobAdoption::Object(BlobAdoptionOutcome::Adopted)
    );
    assert_eq!(
        f.step(&mut pass, now).await.expect("end the same pass"),
        BlobAdoption::Complete { partial: false }
    );
    assert_eq!(f.rows(first), [("p".to_owned(), None)]);
    assert!(f.rows(second).is_empty());
    assert_eq!(f.rows(third), [("p".to_owned(), None)]);
    assert!(hashes.iter().all(|&hash| f.whole(hash)));
    assert!(f.pending_deletes().is_empty());
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn adoption_restarts_after_a_foreign_commit_at_the_blob_ceiling() {
    let f = Rig::new();
    let now = day(10);
    let hashes = [
        f.files.put(b"one candidate"),
        f.files.put(b"another candidate"),
    ];
    let mut pass = f.ready_adoption_window(now, hashes.len()).await;
    let foreign = open_connection(&f.files.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open a foreign connection to the invented database");
    foreign
        .execute(
            "INSERT INTO blobs(rowid, project_id, sha256, size, storage_location, created_at)
             VALUES(9223372036854775807, 'other', ?1, 1, 'disk', 0)",
            ["f".repeat(64)],
        )
        .expect("saturate the table-wide row ID");
    assert_eq!(
        f.step(&mut pass, now)
            .await
            .expect("refuse acting at the ceiling"),
        BlobAdoption::Object(BlobAdoptionOutcome::Deferred)
    );
    assert_eq!(
        f.step(&mut pass, now).await.expect("end the round"),
        BlobAdoption::Complete { partial: false }
    );
    assert!(
        hashes
            .iter()
            .all(|&hash| f.rows(hash).is_empty() && f.whole(hash))
    );
    assert!(f.pending_deletes().is_empty());

    foreign
        .execute("DELETE FROM blobs WHERE rowid=9223372036854775807", [])
        .expect("clear the table-wide ceiling");
    f.observe_adoption_window(&mut pass, now, hashes.len())
        .await;
    assert_eq!(
        f.finish(&mut pass, now).await.outcomes,
        [BlobAdoptionOutcome::Adopted; 2]
    );
    assert!(
        hashes
            .iter()
            .all(|&hash| f.rows(hash) == [("p".to_owned(), None)] && f.whole(hash))
    );
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn orphan_grace_and_bounded_outcomes() {
    let f = Rig::new();
    let now = day(10);
    let edge = wall(now) - GRACE;
    let good: Vec<BlobHash> = (0..3)
        .map(|n| f.files.put(format!("collect {n}").as_bytes()))
        .collect();
    let exact = f.files.put(b"exactly seven days old");
    set_mtime(&f.files.path(exact), edge);
    let young = f.files.put(b"one nanosecond short");
    set_mtime(&f.files.path(young), edge + Duration::from_nanos(1));
    let future = f.files.put(b"dated in the future");
    set_mtime(&f.files.path(future), wall(now) + Duration::from_secs(1));
    let registered = f.files.put(b"registered by the other project");
    f.register("other", registered);
    let linked = f.files.put(b"linked twice");
    fs::hard_link(f.files.path(linked), f.files.temp.path().join("alias")).expect("second link");
    let first = f.files.path(good[0]);
    let shard = first.parent().expect("object shard");
    let symlinked = format!("{}{}", &good[0].to_string()[..4], "f".repeat(60));
    symlink(&first, shard.join(symlinked)).expect("canonical symlink name");
    for i in 0..259 {
        fs::write(shard.join(format!("ignore-{i}")), b"synthetic").expect("add listing work");
    }

    let mut tally = f.adopt_all(now).await;
    assert!(tally.pages >= 3, "{}", tally.pages);
    tally.pages = 0;
    assert_eq!(
        tally,
        Tally {
            pages: 0,
            candidates: 4,
            registered: 1,
            recent: 1,
            unknown: 3,
            missing: 0,
            errors: 0,
            partial: false,
            outcomes: vec![BlobAdoptionOutcome::Adopted; 4],
        }
    );

    let mine: Vec<BlobHash> = good.iter().copied().chain([exact]).collect();
    assert_eq!(f.retire("p", now).await, 0, "the first visit only marks");
    assert_eq!(f.retire("p", now + 7 * DAY_MS - 1).await, 0);
    assert_eq!(f.retire("p", now + 7 * DAY_MS).await, 4);

    let reader = f
        .storage
        .blob_maintenance_writer()
        .object_lock()
        .hold()
        .expect("a reader's custody");
    assert_eq!(
        f.perform(now + 7 * DAY_MS),
        [BlobDeleteOutcome::Deferred; 4]
    );
    assert!(mine.iter().all(|hash| f.whole(*hash)));
    drop(reader);
    assert_eq!(f.perform(now + 7 * DAY_MS), [BlobDeleteOutcome::Deleted; 4]);
    assert!(mine.iter().all(|hash| f.gone(*hash)));
    for hash in [young, future, registered] {
        assert!(f.whole(hash));
    }
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn orphan_collected_despite_daily_due_writes() {
    let f = Rig::new();
    let hash = f.files.put(b"published and never registered");
    let due = f.storage.due_times(owner("p")).expect("due times");
    let revision = || {
        open_connection(&f.files.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open synthetic reader")
            .query_row(
                "SELECT coalesce(sum(revision),0) FROM daemon_config",
                [],
                |r| r.get::<_, i64>(0),
            )
            .expect("due revision")
    };
    for n in 0..=16 {
        let before = revision();
        due.save(DueJob::ExpireContext, day(n + 1))
            .await
            .expect("the day's due write");
        assert!(revision() > before, "day {n}");
        f.daily(day(n)).await;
        // Adopted and marked on day 7, retired and unlinked seven days later.
        assert_eq!(f.gone(hash), n >= 14, "day {n}");
    }
    f.storage.close().await.expect("close invented storage");
}

/// Attaches `bytes` to a new task through the producer path, then removes the name again.
async fn attach_then_unname(f: &Rig, project: &str, bytes: &[u8]) {
    let files = f
        .storage
        .publish_attachments(
            owner(project),
            vec![("a.png".into(), bytes.to_vec())],
            &DeletionExclusion::default(),
        )
        .expect("publish the invented bytes");
    let receipt = f
        .storage
        .retained_write(owner(project), store::Lane::Entities, None)
        .attempt_attached(
            files,
            Box::new(|unit| {
                let task = serde_json::from_value(serde_json::json!({
                    "id": "tsk_t", "title": "Invented", "description": "", "status": "todo",
                    "priority": 2, "labels": [], "created_at": "2026-01-01T00:00:00.000Z",
                    "updated_at": "2026-01-01T00:00:00.000Z", "attempts": 0,
                    "max_attempts": 3, "attachments": ["a.png"]
                }))
                .expect("invented task encodes");
                unit.create(store::Entity::Task(Box::new(task)))?;
                Ok(Some("tsk_t".into()))
            }),
        )
        .await
        .expect("writer receipt");
    assert_eq!(receipt.outcome, WriteOutcome::Committed);
    f.write(|tx| {
        assert_eq!(tx.execute("DELETE FROM task_attachments", [])?, 1);
        Ok(())
    });
}

#[tokio::test]
async fn orphan_transient_name_restarts_grace() {
    for project in ["p", "other"] {
        let f = Rig::new();
        let bytes = b"named for a moment";
        let hash = f.files.put(bytes);
        for n in 0..=17 {
            if n == 10 {
                // Named and unnamed again between the passes of day 9 and day 10.
                attach_then_unname(&f, project, bytes).await;
            }
            f.adopt_all(day(n)).await;
            f.retire("p", day(n)).await;
            f.retire("other", day(n)).await;
            f.perform(day(n));
            assert_eq!(f.gone(hash), n >= 17, "{project}, day {n}");
        }
        f.storage.close().await.expect("close invented storage");
    }
}

#[tokio::test]
async fn orphan_progress_survives_daily_reopen() {
    let mut f = Rig::new();
    let hash = f.files.put(b"collected across restarts");
    for n in 0..=14 {
        f.reopen().await;
        f.daily(day(n)).await;
        assert_eq!(f.gone(hash), n >= 14, "day {n}");
    }
    f.storage.close().await.expect("close invented storage");
}

/// The pages as the listing gives them, without the storage.
fn listing(disk: &DiskBlobStore, now: i64) -> Vec<Vec<BlobHash>> {
    let mut scan = disk
        .scan_orphan_objects(wall(now))
        .expect("start inventory");
    std::iter::from_fn(|| scan.page().map(|page| page.aged)).collect()
}

#[tokio::test]
async fn orphan_refusals_do_not_starve_later_objects() {
    let f = Rig::new();
    let now = day(10);
    for n in 0..140 {
        f.files.put(format!("refused or good {n}").as_bytes());
    }
    // A shard that is listed before the good object cannot be read.
    let first = listing(&f.files.disk, now).concat()[0];
    let unreadable = f.files.path(first).parent().expect("shard").to_owned();
    let mode = |bits| {
        fs::set_permissions(&unreadable, fs::Permissions::from_mode(bits)).expect("shard mode");
    };
    mode(0o000);
    let pages = listing(&f.files.disk, now);
    let listed: usize = pages.iter().map(Vec::len).sum();
    assert!(listed > 129, "{listed}");
    // A page's candidates are taken in hash order, so this one is the very last.
    let good = *pages
        .iter()
        .rev()
        .find_map(|page| page.iter().max_by_key(|hash| hash.to_string()))
        .expect("a listed object");
    for hash in pages.concat() {
        if hash != good {
            fs::write(f.files.path(hash), b"damaged").expect("damage the object");
            set_mtime(&f.files.path(hash), written());
        }
    }
    let tally = f.adopt_all(now).await;
    mode(0o700);
    assert_eq!(tally.count(BlobAdoptionOutcome::Corrupt), listed - 1);
    assert_eq!(tally.count(BlobAdoptionOutcome::Adopted), 1);
    assert_eq!(tally.outcomes.last(), Some(&BlobAdoptionOutcome::Adopted));
    assert_eq!((tally.errors, tally.partial), (1, true));
    assert_eq!(f.rows(good), [("p".to_owned(), None)]);
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn orphan_replaced_by_equal_bytes_keeps_its_grace() {
    let f = Rig::new();
    let bytes = b"put again while it waits";
    let hash = f.files.put(bytes);
    f.daily(day(7)).await;
    assert_eq!(f.rows(hash), [("p".to_owned(), Some(day(7)))]);
    // Another file under the same name, as a publisher whose unit rolled back leaves it.
    fs::remove_file(f.files.path(hash)).expect("remove the first file");
    f.files.put(bytes);
    f.daily(day(14) - 1).await;
    assert!(f.whole(hash));
    f.daily(day(14)).await;
    assert!(f.gone(hash));
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn orphan_unsynced_name_is_not_registered() {
    let f = Rig::new();
    let bytes = b"published, the directory not synced";
    let hash = f.files.put(bytes);
    // A store that may not write fails in the sync, after it has read the object.
    let unsyncing = Arc::new(
        DiskBlobStore::open_read_only(f.files.data.root()).expect("disk store that cannot sync"),
    );
    let writer = f.storage.blob_maintenance_writer();
    let ends = writer
        .begin_blob_names(None)
        .expect("admit naming start")
        .wait()
        .expect("settle naming start")
        .expect("unsaturated naming ends");
    let mut check = names::Check::new(ends, Arc::new(vec![names::Candidate { id: 1, hash }]))
        .expect("allocate the naming window");
    let mut connection =
        open_connection(&f.files.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open a reader for invented names");
    check
        .read(&connection.transaction().expect("pin reader"))
        .expect("read invented names");
    let outcome = adopt(
        writer,
        unsyncing,
        owner("p"),
        hash,
        day(10),
        Arc::new(check),
    )
    .expect("adoption step");
    assert_eq!(outcome, AdoptionTurn::Object(BlobAdoptionOutcome::Unsynced));
    assert!(f.rows(hash).is_empty());
    assert!(f.whole(hash));

    let tally = f.adopt_all(day(10)).await;
    assert_eq!(tally.outcomes, [BlobAdoptionOutcome::Adopted]);
    assert_eq!(f.rows(hash), [("p".to_owned(), None)]);
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn orphan_unknown_commit_and_dropped_waiter() {
    let now = day(10);
    // The adoption's COMMIT is unknown, and landed or was rolled back.
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let mut f = Rig::new();
        let hash = f.files.put(b"unknown adoption");
        let mut pass = f.ready_to_adopt(now).await;
        f.commit.arm(fault).expect("arm the adoption commit");
        assert!(f.step(&mut pass, now).await.is_err(), "{fault:?}");
        let landed = fault == CommitFault::CommittedUnknown;
        let rows = if landed {
            vec![("p".to_owned(), None)]
        } else {
            Vec::new()
        };
        assert_eq!(f.rows(hash), rows, "{fault:?}");
        let objects = f.storage.blob_maintenance_writer().object_lock();
        assert!(
            objects.unless_held(|| ()).expect("probe custody").is_none(),
            "{fault:?}"
        );
        assert_eq!(
            f.retire_page("p", now, None)
                .await
                .expect("retirement observes uncertainty"),
            BlobRetirement::Deferred
        );
        assert!(f.pending_deletes().is_empty(), "{fault:?}");
        assert!(f.whole(hash), "{fault:?}");
        f.reopen().await;
        assert!(
            objects
                .unless_held(|| ())
                .expect("probe after reopen")
                .is_some()
        );
        let tally = f.adopt_all(now).await;
        assert_eq!(tally.registered, usize::from(landed), "{fault:?}");
        assert_eq!(
            tally.count(BlobAdoptionOutcome::Adopted),
            usize::from(!landed),
            "{fault:?}"
        );
        assert_eq!(f.rows(hash), [("p".to_owned(), None)], "{fault:?}");
        assert_eq!(f.retire("p", now).await, 0);
        assert!(f.whole(hash), "{fault:?}");
        assert_eq!(f.retire("p", now + 7 * DAY_MS).await, 1);
        assert!(f.whole(hash), "{fault:?}");
        let through = f
            .storage
            .highest_pending_intent(owner("p"))
            .await
            .expect("read the deletion bound")
            .expect("the committed retirement has an intent");
        let page = f
            .storage
            .replay_pending_blob_page(owner("p"), 0, through, now + 7 * DAY_MS)
            .await
            .expect("start the fresh deletion observation");
        assert!(page.checking);
        assert!(f.whole(hash), "a deletion intent alone cannot unlink");
        loop {
            let page = f
                .storage
                .replay_pending_blob_page(owner("p"), 0, through, now + 7 * DAY_MS)
                .await
                .expect("replay the covered deletion");
            if !page.checking {
                assert_eq!(page.settled, 1);
                assert_eq!(page.next, None);
                assert!(!page.incomplete);
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(f.gone(hash), "{fault:?}");
        f.storage.close().await.expect("close invented storage");
    }

    // The waiter leaves while its unit is queued.
    let f = Rig::new();
    let hash = f.files.put(b"nobody waits for this");
    let mut pass = f.ready_to_adopt(now).await;
    let (release, released) = mpsc::channel::<()>();
    let (entered, writer_entered) = tokio::sync::oneshot::channel();
    let writer = f.storage.blob_maintenance_writer();
    let busy = writer
        .submit(Lane::Maintenance, None, move |_| {
            let _ = entered.send(());
            // A failed assertion drops the sender, so this cannot hang the test.
            Ok(released.recv_timeout(PATIENCE).is_ok())
        })
        .expect("occupy the writer");
    tokio::time::timeout(PATIENCE, writer_entered)
        .await
        .expect("writer entered before the deadline")
        .expect("writer signalled entry");
    let mut waiter = Box::pin(f.step(&mut pass, now));
    let observer = writer.clone();
    // Adoption is the only submission while the occupying callback is held.
    tokio::select! {
        biased;
        result = &mut waiter => panic!("adoption finished before the writer was released: {result:?}"),
        queued = tokio::task::spawn_blocking(move || {
            observer.wait_for_queued_lane_for_test(Lane::Maintenance, PATIENCE)
        }) => {
            assert!(queued.expect("join the queue observer"), "adoption entered the writer queue");
        }
    }
    drop(waiter);
    let objects = writer.object_lock();
    assert!(
        objects
            .unless_held(|| ())
            .expect("probe the custody")
            .is_none(),
        "the queued unit holds the objects"
    );
    release.send(()).expect("release the writer");
    assert!(
        busy.wait().expect("the occupying unit"),
        "writer was released"
    );
    f.write(|_| Ok(()));
    assert_eq!(f.rows(hash), [("p".to_owned(), None)]);
    assert!(f.whole(hash));
    assert!(objects.unless_held(|| ()).expect("probe").is_some());
    f.storage.close().await.expect("close invented storage");

    // The retirement's COMMIT is unknown: nothing is removed until a reopen.
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let mut f = Rig::new();
        let hash = f.files.put(b"unknown retirement");
        f.daily(day(7)).await;
        assert_eq!(f.rows(hash), [("p".to_owned(), Some(day(7)))], "{fault:?}");
        f.commit.arm(fault).expect("arm the retirement commit");
        assert!(
            f.retire_page("p", day(14), None).await.is_err(),
            "{fault:?}"
        );
        assert_eq!(
            f.retire_page("p", day(21), None)
                .await
                .expect("same session"),
            BlobRetirement::Deferred,
            "{fault:?}"
        );
        let landed = fault == CommitFault::CommittedUnknown;
        assert_eq!(
            f.perform(day(21)),
            vec![BlobDeleteOutcome::Deferred; usize::from(landed)],
            "{fault:?}"
        );
        assert!(f.whole(hash), "{fault:?}");
        f.reopen().await;
        f.daily(day(21)).await;
        assert!(f.gone(hash), "{fault:?}");
        f.storage.close().await.expect("close invented storage");
    }
}

#[tokio::test]
async fn orphan_returns_after_unconfirmed_unlink() {
    let f = Rig::new();
    let bytes = b"unlinked and not synced";
    let hash = f.files.put(bytes);
    // One pass value for the whole test: it must not remember what it finished.
    let mut pass = BlobAdoptionPass::default();
    f.finish(&mut pass, day(7)).await;
    f.retire("p", day(7)).await;
    assert_eq!(f.retire("p", day(14)).await, 1);
    let [(_, intent)] = f.pending_deletes()[..] else {
        panic!("one pending deletion");
    };
    let broken = Arc::new(
        DiskBlobStore::with_remove_hooks(f.files.data.root(), || Ok(()), true)
            .expect("disk store whose shard sync fails"),
    );
    let failed = submit_blob_delete_for_test(
        f.storage.blob_maintenance_writer(),
        broken,
        DeletionExclusion::default(),
        owner("p"),
        intent,
        day(14),
    )
    .expect("submit deletion")
    .wait();
    assert!(failed.is_err());
    assert!(f.gone(hash));

    // The unsynced name comes back.
    f.files.put(bytes);
    let tally = f.finish(&mut pass, day(15)).await;
    assert_eq!(tally.outcomes, [BlobAdoptionOutcome::Pending]);
    assert!(f.whole(hash));
    assert_eq!(f.perform(day(15)), [BlobDeleteOutcome::Deleted]);

    // And once more after the intent finished: it is adopted and collected again.
    f.files.put(bytes);
    let tally = f.finish(&mut pass, day(16)).await;
    assert_eq!(tally.outcomes, [BlobAdoptionOutcome::Adopted]);
    f.retire("p", day(16)).await;
    assert_eq!(f.retire("p", day(23)).await, 1);
    assert_eq!(f.perform(day(23)), [BlobDeleteOutcome::Deleted]);
    assert!(f.gone(hash));
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn orphan_adopted_object_backs_up_and_verifies() {
    let files = Fixture::new();
    test_support::seed_backup_generation(&files.temp, &files.data, GENERATION)
        .expect("seed the generation");
    let f = Rig::over(files);
    f.write(|tx| {
        tx.execute(
            "INSERT INTO projects VALUES('p','p','synthetic','active',0,1)",
            [],
        )?;
        Ok(())
    });
    let good = f.files.put(b"adopted and waiting");
    let damaged = f.files.put(b"damaged before adoption");
    fs::write(f.files.path(damaged), b"other bytes").expect("damage the object");
    set_mtime(&f.files.path(damaged), written());
    let tally = f.adopt_all(day(8)).await;
    assert_eq!(tally.count(BlobAdoptionOutcome::Adopted), 1);
    assert_eq!(tally.count(BlobAdoptionOutcome::Corrupt), 1);
    assert!(f.rows(damaged).is_empty());

    let storage = f.storage.clone();
    let name = tokio::task::spawn_blocking(move || {
        storage.backup(owner("p"), &DeletionExclusion::default(), GENERATION)
    })
    .await
    .expect("backup worker")
    .expect("backup");
    let hex = good.to_string();
    let copied = f
        .files
        .temp
        .path()
        .join("data/backups")
        .join(name)
        .join("blobs/sha256")
        .join(&hex[..2])
        .join(&hex[2..4])
        .join(hex);
    assert_eq!(
        fs::read(copied).expect("the backup holds the adopted object"),
        b"adopted and waiting"
    );
    let report = f
        .storage
        .verified_status(
            owner("p"),
            "p",
            VerifyOptions {
                quick: false,
                blobs: true,
                deadline: Instant::now() + PATIENCE,
                rows_per_walk: 1024,
            },
        )
        .await
        .expect("live verify");
    assert_eq!(report.verification.findings(), []);
    f.storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn adoption_releases_its_snapshot_after_eight_projects() {
    let f = Rig::new();
    let hash = f
        .files
        .put(b"named in the ninth project after the first observation");
    f.write(|tx| {
        for n in 0..9 {
            tx.execute(
                "INSERT INTO blobs(project_id,sha256,size,storage_location,created_at)
                 VALUES(?1,?2,1,'disk',0)",
                params![format!("seed-{n:02}"), format!("{n:064x}")],
            )?;
        }
        Ok(())
    });
    let mut pass = BlobAdoptionPass::default();
    let now = day(10);
    loop {
        let step = f
            .step(&mut pass, now)
            .await
            .expect("look at the first projects");
        match step {
            BlobAdoption::Page {
                candidates: 0,
                registered: 0,
                ..
            } => {}
            BlobAdoption::Checking => break,
            other => panic!("unexpected first comparison reply: {other:?}"),
        }
    }
    assert_eq!(pass.registration_after.as_deref(), Some("seed-07"));
    assert_eq!(
        pass.registration_remaining.as_deref(),
        Some([hash].as_slice())
    );

    // WAL allows a commit with the prior reader still open. Only a new
    // snapshot will see the ninth project's new registration.
    f.register("seed-08", hash);
    assert!(matches!(
        f.step(&mut pass, now)
            .await
            .expect("resume the registration look"),
        BlobAdoption::Page {
            candidates: 0,
            registered: 1,
            ..
        }
    ));
    assert!(f.finish(&mut pass, now).await.outcomes.is_empty());
    assert_eq!(f.rows(hash), [("seed-08".to_owned(), None)]);
    assert!(f.whole(hash));
    f.storage.close().await.expect("close invented storage");
}
