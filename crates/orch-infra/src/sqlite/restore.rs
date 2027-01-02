//! Switched-off T23 restore: R138 steps 2 to 5. Nothing calls this.
//!
//! [`stage`] builds the whole restored state below `restore-staging-<random>/`
//! in the data directory and makes the empty directory for the replaced state.
//! It writes no marker, moves nothing and opens no database at a live name. A
//! failure leaves what was built: R138 has the next command or start remove it
//! unread, which [`sweep`] does. [`swap`] publishes the marker and moves the
//! members (for an archive import it publishes a marker of its own and leaves
//! the moves to that import's recovery), and [`finish`] checks what it left and
//! removes the marker;
//! [`recover`] admits recovery of a marked restore and clears eligible
//! temporary marker files. [`continue_restore`] finishes a stopped restore and
//! [`abandon_restore`] undoes one. No command reaches either.
//! [`confirm`] lists what R78 names, takes the answer and stages only the plan
//! that was answered. [`facade`] joins these into the offline command's forms.
//! Only the daemon crate's typed entry calls it, and no command is registered.
//!
//! The staged copy is the one database written and the scratch directory holds
//! the one blob tree written. No live blob is read or written (R124).
use super::{
    ConnectionRole, Result, SqliteError, Synchronous,
    migrations::migrate,
    open_connection,
    verify::{CopyWalks, check_copy},
};
use crate::{
    blob::BlobHash,
    data_dir::{
        DataDir, Holder, LockKind,
        backup::restore::{self, Entry, Kind},
        confined::{ConfinedDir, ConfinedError, FileAccess},
    },
};
use jiff::Timestamp;
use orch_core::{clock::iso_from_epoch_ms, store::leases::Lease};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, types::ValueRef};
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::ffi::OsStr;
use std::{
    collections::BTreeSet,
    ffi::OsString,
    io::{self, Read, Write},
    os::fd::{AsFd, BorrowedFd},
    path::Path,
    time::Duration,
};

pub(crate) mod abandon_restore;
pub(crate) mod archive_session;
mod close;
pub(crate) mod confirm;
pub(crate) mod continue_restore;
pub(crate) mod facade;
pub(crate) mod finish;
pub(crate) mod held;
mod layout;
mod marker;
mod process_check;
mod recover;
#[cfg(test)]
mod stop_intents;
pub(crate) mod swap;
mod sweep;
pub use sweep::{Swept, sweep};

/// R138's crash witness: a restore says what it is about to change on the disk
/// and that it has changed it, beside the gate of each step where there is one.
/// Nothing hears it unless a test armed this thread.
#[cfg(test)]
pub(crate) mod cut {
    use std::{cell::RefCell, ffi::OsStr, os::fd::AsFd, path::PathBuf};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Edge {
        Before,
        /// Half of one file has been written.
        Mid,
        After,
    }

    /// The edge, the change and what it changes: a rename names its destination
    /// and then its source, every other change one path.
    type Observer = Box<dyn FnMut(Edge, &'static str, &[PathBuf])>;

    thread_local! {
        static OBSERVER: RefCell<Option<Observer>> = const { RefCell::new(None) };
        /// The file that is cut in its middle, and the bytes that still go out
        /// before the cut.
        static HALF: RefCell<Option<(u64, PathBuf)>> = const { RefCell::new(None) };
        /// The folder that the armed test works in: [`held`] looks there.
        static WITHIN: RefCell<PathBuf> = const { RefCell::new(PathBuf::new()) };
    }

    /// Hear of every change to what lies below `within`.
    pub(crate) fn arm(within: PathBuf, observer: Observer) {
        WITHIN.set(within);
        OBSERVER.set(Some(observer));
    }

    pub(crate) fn disarm() {
        OBSERVER.set(None);
    }

    fn armed() -> bool {
        OBSERVER.with_borrow(Option::is_some)
    }

    fn tell(edge: Edge, op: &'static str, targets: &[PathBuf]) {
        OBSERVER.with_borrow_mut(|observer| {
            if let Some(observer) = observer {
                observer(edge, op, targets);
            }
        });
    }

    /// One change: told before it when made, and after it when dropped.
    pub(crate) struct Change(Option<(&'static str, Vec<PathBuf>)>);

    fn begin(op: &'static str, targets: impl FnOnce() -> Vec<PathBuf>) -> Change {
        let change = Change(armed().then(|| (op, targets())));
        if let Some((op, targets)) = &change.0 {
            tell(Edge::Before, op, targets);
        }
        change
    }

    pub(crate) fn change(op: &'static str, target: impl FnOnce() -> PathBuf) -> Change {
        begin(op, || vec![target()])
    }

    pub(crate) fn rename(
        from: impl AsFd,
        from_name: impl AsRef<OsStr>,
        to: impl AsFd,
        to_name: impl AsRef<OsStr>,
    ) -> Change {
        begin("rename", || {
            vec![entry(to, to_name), entry(from, from_name)]
        })
    }

    impl Drop for Change {
        fn drop(&mut self) {
            if let Some((op, targets)) = &self.0
                && !std::thread::panicking()
            {
                tell(Edge::After, op, targets);
            }
        }
    }

    /// Where below the armed folder the file of a held descriptor lies now,
    /// found by its device and inode. Nothing is opened but directories, so no
    /// lock that the process holds is let go.
    pub(crate) fn held(fd: impl AsFd) -> PathBuf {
        use nix::sys::stat::{fstat, lstat};

        let sought = fstat(fd.as_fd()).expect("a held descriptor");
        let mut pending = vec![WITHIN.with_borrow(Clone::clone)];
        let mut found = Vec::new();
        while let Some(path) = pending.pop() {
            let stat = lstat(&path).expect("an entry");
            if (stat.st_dev, stat.st_ino) == (sought.st_dev, sought.st_ino) {
                found.push(path.clone());
            }
            if std::fs::symlink_metadata(&path).expect("an entry").is_dir() {
                for entry in std::fs::read_dir(&path).expect("a directory") {
                    pending.push(entry.expect("an entry").path());
                }
            }
        }
        assert_eq!(found.len(), 1, "a held file has one path: {found:?}");
        found.remove(0)
    }

    pub(crate) fn entry(dir: impl AsFd, name: impl AsRef<OsStr>) -> PathBuf {
        held(dir).join(name.as_ref())
    }

    /// Cut the file of `size` bytes that is written next in its middle.
    pub(crate) fn halve(size: u64, target: impl FnOnce() -> PathBuf) {
        if armed() {
            HALF.set(Some((size / 2, target())));
        }
    }

    /// As much of `bytes` as goes out before the cut in the middle.
    pub(crate) fn part(bytes: &[u8]) -> &[u8] {
        match HALF.take() {
            None => bytes,
            Some((0, target)) => {
                tell(Edge::Mid, "write", &[target]);
                bytes
            }
            Some((left, target)) => {
                let now = usize::try_from(left).map_or(bytes.len(), |left| left.min(bytes.len()));
                HALF.set(Some((left - now as u64, target)));
                &bytes[..now]
            }
        }
    }
}

/// [`swap::Record`] holds one.
pub(crate) use marker::Confirmation;

/// The staged file and the `daemon_config` key that hold the generation.
const GENERATION: &str = "generation";
/// The most that is read of either before it is refused.
const GENERATION_BYTES: u64 = 64;
/// What the names of the two directories of one restore begin with.
const STAGING: &str = "restore-staging-";
const PRE_RESTORE: &str = "pre-restore-";

/// The 32 hex digits of a scratch name.
fn random_hex() -> String {
    const HEX: [char; 16] = [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
    ];
    nanoid::nanoid!(32, &HEX)
}

/// One id as `nanoid` makes it by default, with nothing before or after.
pub(super) fn is_generation(id: &str) -> bool {
    id.len() == 21
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// What restore step 1 established. Staging takes it as given, apart from the
/// backup's files, which it checks again, and writes nothing unless all holds.
pub(crate) struct Preconditions<'a> {
    /// R76: the backup, and what its manifest says it holds.
    pub backup: &'a ConfinedDir,
    pub kind: Kind,
    pub schema_version: u32,
    pub files: &'a [Entry<'a>],
    /// R117: no two task ids of one fold key, the index that keeps them so, and
    /// no workspace a task may not own; the adopted ones listed and disclosed.
    pub task_ids_and_workspaces_checked: bool,
    /// R100: no process that either state records is alive.
    pub no_recorded_process_alive: bool,
    /// R78, R133 and D-1: disclosed and confirmed. [`confirm::stage`] also holds
    /// R78's list to the one that was confirmed.
    pub confirmed: bool,
    /// B11: the backup's size fits above the disk floor.
    pub space_checked: bool,
    /// R77.
    pub generations: Generations,
    /// R115: an archive import's confirmed canonical project directory, which
    /// staging binds into the staged database. `None` for a plain restore, which
    /// leaves what the backup records.
    pub project_directory: Option<&'a str>,
}

impl Preconditions<'_> {
    fn established(&self) -> Result<()> {
        if !(self.task_ids_and_workspaces_checked
            && self.no_recorded_process_alive
            && self.confirmed
            && self.space_checked)
        {
            return Err(refused("a check of restore step 1 is not established"));
        }
        Ok(())
    }
}

/// R77: the highest generation number each record holds, 0 where it holds none.
/// The stored generation is a fresh id and not this number.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Generations {
    pub replaced_file: u64,
    pub replaced_database: u64,
    pub backup: u64,
}

impl Generations {
    fn next(self) -> Result<u64> {
        self.replaced_file
            .max(self.replaced_database)
            .max(self.backup)
            .checked_add(1)
            .ok_or_else(|| refused("no generation is left above the highest recorded"))
    }
}

/// What a marker (R138 step 3) and the restore's report need from staging.
#[derive(Debug)]
pub(crate) struct Staged {
    /// The scratch directory's name in the data directory.
    pub directory: String,
    /// The empty directory's name below `backups/`.
    pub pre_restore: String,
    /// R77: one above the highest number recorded. Nothing stores it.
    pub number: u64,
    /// The new generation, as `daemon_config` and the `generation` file hold it.
    pub generation: String,
    pub lineage: String,
    pub database_sha256: String,
    /// Each ended lease with its project.
    pub ended: Vec<(String, Lease)>,
    directories: StageDirectories,
}

#[derive(Debug)]
struct StageDirectories {
    staging: ConfinedDir,
    backups: ConfinedDir,
    replaced: ConfinedDir,
}

impl Staged {
    fn check_directories(&self, root: &ConfinedDir) -> Result<()> {
        let dirs = &self.directories;
        root.check_child_dir_no_mount(&self.directory, &dirs.staging)?;
        root.check_child_dir_no_mount("backups", &dirs.backups)?;
        dirs.backups
            .check_child_dir_no_mount(&self.pre_restore, &dirs.replaced)?;
        Ok(())
    }

    /// Discard only the scratch that this staging call acquired. A change of
    /// custody or an existing marker leaves recovery to its own entry point.
    fn discard(&self, root: &ConfinedDir) -> Result<()> {
        if root.has_entry(marker::NAME.as_ref())? {
            return Err(refused("a marker of an unfinished restore stands"));
        }
        self.check_directories(root)?;
        let dirs = &self.directories;
        dirs.staging.remove_contents()?;
        root.remove_empty_child(&self.directory, &dirs.staging)?;
        dirs.backups
            .remove_empty_child(&self.pre_restore, &dirs.replaced)?;
        dirs.backups.sync()?;
        Ok(root.sync()?)
    }
}

#[cfg(test)]
impl StageDirectories {
    /// Cut-point fixtures construct their staged members directly on disk.
    fn fixture(root: &ConfinedDir, directory: &str, pre_restore: &str) -> Self {
        let staging = root.open_dir_no_mount(directory).expect("fixture staging");
        let backups = root.open_dir_no_mount("backups").expect("fixture backups");
        let replaced = backups
            .open_dir_no_mount(pre_restore)
            .expect("fixture archive");
        Self {
            staging,
            backups,
            replaced,
        }
    }
}

/// The points at which a test changes or fails the staging.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Point {
    Verified,
    Stamped,
    Hashed,
    ReadBack,
    Written,
}

/// Every sync staging itself owes goes through one of these, so that a test can
/// see which descriptors were synced and fail any one of them.
type Fsync<'a> = &'a mut dyn FnMut(BorrowedFd<'_>) -> io::Result<()>;

/// The caller holds `data` under the restore lock from step 1 on.
pub(crate) fn stage(data: &DataDir, pre: &Preconditions<'_>, now_ms: i64) -> Result<Staged> {
    stage_at(
        data,
        pre,
        now_ms,
        format!("{STAGING}{}", random_hex()),
        &mut |fd| nix::unistd::fsync(fd).map_err(io::Error::from),
        #[cfg(test)]
        &mut |_, _| Ok(()),
    )
}

fn stage_at(
    data: &DataDir,
    pre: &Preconditions<'_>,
    now_ms: i64,
    directory: String,
    fsync: Fsync<'_>,
    #[cfg(test)] probe: &mut dyn FnMut(Point, &Path) -> io::Result<()>,
) -> Result<Staged> {
    stage_checked(
        data,
        pre,
        now_ms,
        directory,
        None,
        fsync,
        #[cfg(test)]
        probe,
    )
}

/// The caller's look at the staged database, before anything is done to it. An
/// archive import's copy still records the source's project directory there:
/// the stamp binds the selected one afterwards.
type Third<'a> = &'a dyn Fn(&Path) -> Result<()>;

/// Stage a confirmed restore, checking the disclosures against the copied bytes.
fn stage_disclosed(
    data: &DataDir,
    pre: &Preconditions<'_>,
    third: Third<'_>,
    now_ms: i64,
) -> Result<Staged> {
    stage_checked(
        data,
        pre,
        now_ms,
        format!("{STAGING}{}", random_hex()),
        Some(third),
        &mut |fd| nix::unistd::fsync(fd).map_err(io::Error::from),
        #[cfg(test)]
        &mut |_, _| Ok(()),
    )
}

fn stage_checked(
    data: &DataDir,
    pre: &Preconditions<'_>,
    now_ms: i64,
    directory: String,
    third: Option<Third<'_>>,
    fsync: Fsync<'_>,
    #[cfg(test)] probe: &mut dyn FnMut(Point, &Path) -> io::Result<()>,
) -> Result<Staged> {
    pre.established()?;
    let number = pre.generations.next()?;
    let at = Timestamp::from_millisecond(now_ms).map_err(|e| refused(e.to_string()))?;
    let pre_restore = format!("{PRE_RESTORE}{}", at.strftime("%Y%m%dT%H%M%S%.9fZ"));
    restore::verify(pre.backup, pre.kind, pre.schema_version, pre.files)
        .map_err(|e| refused(e.to_string()))?;

    let root = data.root();
    #[cfg(test)]
    let change = cut::change("create", || cut::entry(root, &directory));
    let staging = root.claim_dir_private(&directory)?;
    #[cfg(test)]
    drop(change);
    let path = data.database_path().with_file_name(&directory);
    #[cfg(test)]
    probe(Point::Verified, &path)?;
    root.check_child_dir_no_mount(&directory, &staging)?;
    restore::copy_into(pre.backup, pre.kind, pre.files, &staging)
        .map_err(|e| refused(e.to_string()))?;
    // The third read, from the bytes that will be installed.
    if let Some(third) = third {
        root.check_child_dir_no_mount(&directory, &staging)?;
        third(&path.join("orch.db"))?;
    }
    root.check_child_dir_no_mount(&directory, &staging)?;
    upgrade(&staging, &path, now_ms)?;

    let full = pre.kind == Kind::Full;
    let database = path.join("orch.db");
    root.check_child_dir_no_mount(&directory, &staging)?;
    let (lineage, generation, ended) = stamp(
        &database,
        now_ms,
        full.then_some(pre.files),
        pre.project_directory,
    )?;
    #[cfg(test)]
    probe(Point::Stamped, &path)?;

    // SQLite has closed the database. Read it back between two equal hashes,
    // with nothing but staged members beside it both times.
    let members: &[&str] = if full {
        &["blobs", "orch.db", "repos"]
    } else {
        &["orch.db"]
    };
    let seal = || -> Result<String> {
        root.check_child_dir_no_mount(&directory, &staging)?;
        if staging.list()? != members.iter().map(OsString::from).collect::<Vec<_>>() {
            return Err(refused("an entry that is not a staged member is left"));
        }
        hash_database(&staging)
    };
    let database_sha256 = seal()?;
    #[cfg(test)]
    probe(Point::Hashed, &path)?;
    read_back(&database, &lineage, &generation, pre.project_directory)?;
    #[cfg(test)]
    probe(Point::ReadBack, &path)?;
    // Before the second hash, so what is checked is what is installed. A
    // database-only copy holds no objects, and no live one is read (R124).
    if full {
        root.check_child_dir_no_mount(&directory, &staging)?;
        check_copy(&database, &staging, CopyWalks::TasksAndRetries)
            .map_err(|e| refused(e.to_string()))?;
    }
    if seal()? != database_sha256 {
        return Err(refused("the staged database changed between its hashes"));
    }

    {
        #[cfg(test)]
        let change = cut::change("create", || cut::entry(&staging, GENERATION));
        let mut file = staging.create_file(GENERATION)?;
        #[cfg(test)]
        drop(change);
        #[cfg(test)]
        let change = cut::change("write", || cut::held(&file));
        file.write_all(generation.as_bytes())?;
        #[cfg(test)]
        drop(change);
    }
    #[cfg(test)]
    let change = cut::change("create", || cut::entry(&staging, "spool"));
    staging.create_dir("spool")?;
    #[cfg(test)]
    drop(change);
    #[cfg(test)]
    probe(Point::Written, &path)?;
    if read_generation(&staging)? != generation {
        return Err(refused(
            "the generation file does not hold what was written",
        ));
    }
    // Each of the syncs below is also a change that the crash witness hears of.
    #[cfg(test)]
    let mut heard = |fd: BorrowedFd<'_>| {
        let _change = cut::change("sync", || cut::held(fd));
        fsync(fd)
    };
    #[cfg(test)]
    let fsync: Fsync<'_> = &mut heard;
    walk_staged_tree(
        &staging,
        0,
        fsync,
        #[cfg(test)]
        &|_| Ok(()),
    )?;
    fsync(root.as_fd())?;

    let backups = match root.open_dir_no_mount("backups") {
        Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            #[cfg(test)]
            let _change = cut::change("create", || cut::entry(root, "backups"));
            root.claim_dir_private("backups")?
        }
        result => result?,
    };
    #[cfg(test)]
    let change = cut::change("create", || cut::entry(&backups, &pre_restore));
    let replaced = backups.claim_dir_private(&pre_restore)?;
    #[cfg(test)]
    drop(change);
    for dir in [&replaced, &backups, root] {
        fsync(dir.as_fd())?;
    }
    Ok(Staged {
        directory,
        pre_restore,
        number,
        generation,
        lineage,
        database_sha256,
        ended,
        directories: StageDirectories {
            staging,
            backups,
            replaced,
        },
    })
}

/// Bring the staged copy up with the shipped migrations. The runner works on a
/// data directory, so the copy is lent one of its own inside the scratch
/// directory. The runner's lock and its copy from before the migration land
/// there, and all of it is removed again. A copy at the current schema has its
/// recorded history checked and nothing else.
fn upgrade(staging: &ConfinedDir, path: &Path, now_ms: i64) -> Result<()> {
    const WORK: &str = "upgrade";
    #[cfg(test)]
    let change = cut::change("create", || cut::entry(staging, WORK));
    let work = staging.create_dir(WORK)?;
    #[cfg(test)]
    drop(change);
    #[cfg(test)]
    let change = cut::rename(staging, "orch.db", &work, "orch.db");
    staging.rename("orch.db", &work, "orch.db")?;
    #[cfg(test)]
    drop(change);
    {
        #[cfg(test)]
        let change = cut::change("lock", || cut::entry(&work, "orch.lock"));
        let data = DataDir::acquire(
            &path.join(WORK),
            &Holder {
                kind: LockKind::Restore,
                pid: std::process::id(),
                started_at: iso_from_epoch_ms(now_ms),
                binary_version: env!("CARGO_PKG_VERSION").into(),
                executable: "restore-staging".into(),
            },
        )
        .map_err(|e| refused(e.to_string()))?;
        #[cfg(test)]
        drop(change);
        // SQLite opens the database by name.
        staging.check_child_dir(WORK, data.root())?;
        #[cfg(test)]
        let change = cut::change("open", || path.join(WORK).join("orch.db"));
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)?;
        #[cfg(test)]
        drop(change);
        #[cfg(test)]
        let change = cut::change("migrate", || path.join(WORK).join("orch.db"));
        migrate(&data, &mut conn)?;
        #[cfg(test)]
        drop(change);
        #[cfg(test)]
        let change = cut::change("journal-mode", || path.join(WORK).join("orch.db"));
        single_file(&conn)?;
        #[cfg(test)]
        drop(change);
        // The close that the end of this block makes, made where it is heard.
        #[cfg(test)]
        {
            let change = cut::change("close", || path.join(WORK).join("orch.db"));
            drop(conn);
            drop(change);
        }
    }
    #[cfg(test)]
    let change = cut::rename(&work, "orch.db", staging, "orch.db");
    work.rename("orch.db", staging, "orch.db")?;
    #[cfg(test)]
    drop(change);
    #[cfg(test)]
    let change = cut::change("empty", || cut::held(&work));
    work.remove_contents()?;
    #[cfg(test)]
    drop(change);
    #[cfg(test)]
    let _change = cut::change("unlink", || cut::entry(staging, WORK));
    Ok(staging.remove_empty_child(WORK, &work)?)
}

/// A rollback journal, gone at commit: the one file is then the whole database.
fn single_file(conn: &Connection) -> Result<()> {
    let journal: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
    if journal != "delete" {
        return Err(refused("the staged database kept its log"));
    }
    Ok(())
}

/// The lineage, the generation and the ended leases, each with its project.
type Stamp = (String, String, Vec<(String, Lease)>);

/// In one transaction: every lease ended and its run closed, backup stop intents
/// completed, a new lineage and generation, an archive import's project
/// directory, and dispatch saved off with a restore origin. A database-only
/// restore also clears every blob's unnamed mark and completes its pending blob
/// deletions. Then checks and a close that leaves no log.
fn stamp(
    database: &Path,
    now_ms: i64,
    full: Option<&[Entry<'_>]>,
    project_directory: Option<&str>,
) -> Result<Stamp> {
    let mut conn = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    conn.busy_timeout(Duration::from_secs(5))?;
    #[cfg(test)]
    let change = cut::change("journal-mode", || database.to_owned());
    single_file(&conn)?;
    #[cfg(test)]
    drop(change);
    conn.pragma_update(None, "synchronous", 2)?;
    #[cfg(test)]
    let change = cut::change("transaction", || database.to_owned());
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // Before the lineage changes, so an error leaves the copy as it was.
    let ended = close::end_leases(&tx, now_ms)?;
    // A backup's process records cannot authorize a stop after restore.
    tx.execute(
        "UPDATE intents SET done_at=?1 WHERE kind='process.stop' AND done_at IS NULL",
        [now_ms],
    )?;
    // A database-only restore keeps the live object files (R124), and the copy
    // cannot know what was named after it was made. So unnamed days start again
    // and no deletion decided before is carried out. An object left without a
    // registration is one that nothing registers, for the sweep to adopt.
    if full.is_none() {
        tx.execute(
            "UPDATE blobs SET unreferenced_since=NULL WHERE unreferenced_since IS NOT NULL",
            [],
        )?;
        tx.execute(
            "UPDATE intents SET done_at=?1 WHERE kind='blob.delete' AND done_at IS NULL",
            [now_ms],
        )?;
    }
    let lineage: String = tx.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
    let replaced = tx.execute(
        "UPDATE daemon_config SET value=?1, revision=revision+1 WHERE key='lineage'",
        [&lineage],
    )?;
    if replaced != 1 {
        return Err(refused("the backup's database holds no lineage"));
    }
    let generation = nanoid::nanoid!();
    tx.execute(
        "INSERT INTO daemon_config(key,value,revision) VALUES('generation',?1,1)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value, revision=revision+1",
        [&generation],
    )?;
    confirm::bind_archive_destination(&tx, project_directory)?;
    super::storage::save_dispatch_off(&tx, Some("restore"))?;
    if tx
        .prepare("SELECT 1 FROM intents WHERE kind='process.stop' AND done_at IS NULL")?
        .exists([])?
    {
        return Err(refused(
            "the staged database still holds pending stop intents",
        ));
    }
    close::read_back_closure(&tx, &ended, &lineage)?;
    #[cfg(test)]
    drop(change);
    #[cfg(test)]
    let change = cut::change("commit", || database.to_owned());
    tx.commit()?;
    #[cfg(test)]
    drop(change);
    check(&conn, full)?;
    #[cfg(test)]
    let change = cut::change("close", || database.to_owned());
    conn.close().map_err(|(_, error)| error)?;
    #[cfg(test)]
    drop(change);
    Ok((lineage, generation, ended))
}

/// The generation the file in `dir` holds: one id as `nanoid` makes it by
/// default, with nothing before or after.
fn read_generation(dir: &ConfinedDir) -> Result<String> {
    read_generation_file(dir.open_file(GENERATION, FileAccess::Untrusted)?)
}

pub(super) fn read_generation_file(file: impl Read) -> Result<String> {
    let mut bytes = Vec::new();
    file.take(GENERATION_BYTES + 1).read_to_end(&mut bytes)?;
    String::from_utf8(bytes)
        .ok()
        .filter(|id| is_generation(id))
        .ok_or_else(|| refused("the generation file holds no generation"))
}

/// `quick_check`, `foreign_key_check` and, for a full backup, that the copied
/// blobs are the registered ones and every reference has a registration.
fn check(conn: &Connection, full: Option<&[Entry<'_>]>) -> Result<()> {
    let mut statement = conn.prepare("PRAGMA quick_check")?;
    let mut rows = statement.query([])?;
    if !rows
        .next()?
        .is_some_and(|r| r.get_ref(0).ok() == Some(ValueRef::Text(b"ok")))
        || rows.next()?.is_some()
    {
        return Err(refused("the staged database fails quick_check"));
    }
    if conn.prepare("PRAGMA foreign_key_check")?.exists([])? {
        return Err(refused("the staged database fails foreign_key_check"));
    }
    let Some(files) = full else {
        return Ok(());
    };
    let copied = files
        .iter()
        .filter(|file| file.name != "orch.db")
        .map(|file| (file.sha256.to_owned(), i64::try_from(file.size).ok()))
        .collect::<BTreeSet<_>>();
    let registered = conn
        .prepare("SELECT sha256, size FROM blobs")?
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, Some(r.get::<_, i64>(1)?)))
        })?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    if copied != registered {
        return Err(refused("the copied blobs are not the registered ones"));
    }
    // The same references as the backup's own check in `sqlite/backup.rs`.
    let dangling: bool = conn.query_row(
        "SELECT EXISTS (
           SELECT 1 FROM task_blob_refs r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256,b.size)=(r.project_id,r.sha256,r.size))
           UNION ALL
           SELECT 1 FROM entity_blob_refs r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256,b.size)=(r.project_id,r.sha256,r.size))
           UNION ALL
           SELECT 1 FROM retry_blob_refs r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256,b.size)=(r.project_id,r.sha256,r.size))
           UNION ALL
           SELECT 1 FROM task_attachments r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256)=(r.project_id,r.sha256))
           UNION ALL
           SELECT 1 FROM run_events r WHERE CASE WHEN substr(ltrim(r.payload,char(9,10,13,32)),1,1)='[' THEN
             NOT (json_array_length(r.payload)=2 AND json_extract(r.payload,'$[0]') IS 'orch.event.blob.v1'
               AND EXISTS (SELECT 1 FROM blobs b WHERE b.project_id=r.project_id
                 AND b.sha256=json_extract(r.payload,'$[1]')))
             ELSE 0 END
         )",
        [],
        |r| r.get(0),
    )?;
    if dangling {
        return Err(refused("a blob reference has no registration"));
    }
    Ok(())
}

/// Open the closed file once more and hold it to what was written.
fn read_back(
    database: &Path,
    lineage: &str,
    generation: &str,
    project_directory: Option<&str>,
) -> Result<()> {
    let conn = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    // A longer value is not read; it equals no generation.
    let found: (String, Option<String>, i64) = conn.query_row(
        "SELECT (SELECT value FROM daemon_config WHERE key='lineage'),
                (SELECT value FROM daemon_config
                 WHERE key='generation' AND length(CAST(value AS BLOB))<=?1),
                (SELECT count(*) FROM leases)",
        [GENERATION_BYTES as i64],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    confirm::check_archive_destination(&conn, project_directory)?;
    conn.close().map_err(|(_, error)| error)?;
    if found != (lineage.to_owned(), Some(generation.to_owned()), 0) {
        return Err(refused(
            "the staged database does not hold what was written",
        ));
    }
    Ok(())
}

fn hash_database(staging: &ConfinedDir) -> Result<String> {
    hash_database_file(staging.open_file("orch.db", FileAccess::Untrusted)?)
}

fn hash_database_file(mut file: impl Read) -> Result<String> {
    let mut digest = Sha256::new();
    io::copy(&mut file, &mut digest)?;
    Ok(BlobHash::from_digest(digest.finalize().into()).to_string())
}

/// Visit every member of the held staged tree without crossing mounts. The
/// layout is shallow (a blob is at depth five); cap depth even on drift.
fn walk_staged_tree(
    dir: &ConfinedDir,
    depth: usize,
    visit: Fsync<'_>,
    #[cfg(test)] probe: &dyn Fn(&OsStr) -> io::Result<()>,
) -> Result<()> {
    if depth >= 8 {
        return Err(refused("the staged tree exceeds its depth bound"));
    }
    for name in dir.list()? {
        #[cfg(test)]
        probe(&name)?;
        match dir.open_dir_no_mount(&name) {
            Ok(child) => walk_staged_tree(
                &child,
                depth + 1,
                visit,
                #[cfg(test)]
                probe,
            )?,
            Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotADirectory => {
                visit(
                    dir.open_file_no_mount(&name, FileAccess::Untrusted)?
                        .as_fd(),
                )?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(visit(dir.as_fd())?)
}

fn refused(message: impl Into<String>) -> SqliteError {
    io::Error::other(format!("restore staging refused: {}", message.into())).into()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "restore/preview/reader_limits_tests.rs"]
mod reader_limits_tests;

#[cfg(all(test, target_os = "linux"))]
mod database_only_blob_tests {
    use super::*;
    use crate::blob::{BlobAdoption, BlobAdoptionOutcome, BlobAdoptionPass, DiskBlobStore};
    use crate::sqlite::{
        BlobDeleteOutcome, BlobRetirement, DeletionExclusion, SqliteStorage, StorageOptions,
        intents::Intents, submit_blob_delete, test_support,
    };
    use orch_core::store::{Caller, Principal, intents::IntentPayload};
    use rusqlite::params;
    use std::sync::Arc;

    const DAY_MS: i64 = 86_400_000;
    /// The mark that the restored copy holds, long before the restore.
    const MARKED_MS: i64 = 1_000;
    /// Later than any file written here by more than the seven days of adoption.
    const RESTORED_MS: i64 = 4_000_000_000_000;

    fn owner() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    /// An older copy of a database beside the live object files: one object is
    /// registered and marked, the other was retired and waits for its deletion.
    struct Copied {
        _temp: tempfile::TempDir,
        data: Arc<DataDir>,
        disk: DiskBlobStore,
        marked: BlobHash,
        retired: BlobHash,
        intent: u64,
    }

    const MARKED: &[u8] = b"registered and marked in the copy";

    impl Copied {
        fn new() -> Self {
            let (temp, data) = crate::sqlite::test_data();
            orch_core::test_support::assert_hermetic(temp.path());
            let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
                .expect("open a synthetic database");
            migrate(&data, &mut conn).expect("initialize the synthetic database");
            let disk = DiskBlobStore::open(data.root()).expect("open synthetic object store");
            let marked = disk.put(MARKED).expect("publish invented bytes");
            let retired = disk
                .put(b"retired before the copy was made")
                .expect("publish invented bytes");
            let tx = conn.transaction().expect("start the seed");
            tx.execute(
                "INSERT INTO blobs VALUES('p',?1,?2,'disk',0,?3)",
                params![marked.to_string(), MARKED.len() as i64, MARKED_MS],
            )
            .expect("seed a marked registration");
            let intent = Intents::new(&tx, &owner())
                .add_intent(
                    &IntentPayload::BlobDelete {
                        hash: retired.to_string(),
                    },
                    MARKED_MS,
                )
                .expect("seed a pending deletion")
                .id;
            tx.commit().expect("commit the seed");
            drop(conn);
            Self {
                _temp: temp,
                data: Arc::new(data),
                disk,
                marked,
                retired,
                intent,
            }
        }

        /// The mark of the registration and whether the deletion is pending.
        fn state(&self) -> (Option<i64>, bool) {
            let conn = Connection::open(self.data.database_path()).expect("open the stamped copy");
            conn.query_row(
                "SELECT (SELECT unreferenced_since FROM blobs WHERE sha256=?1),
                        EXISTS(SELECT 1 FROM intents WHERE id=?2 AND done_at IS NULL)",
                params![self.marked.to_string(), self.intent as i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read the stamped rows")
        }

        fn open(&self) -> SqliteStorage {
            let options = StorageOptions {
                unbounded_read_admission: true,
                ..StorageOptions::default()
            };
            test_support::open(self.data.clone(), options)
                .expect("open the restored copy")
                .0
        }
    }

    #[tokio::test]
    async fn database_only_restore_restarts_blob_grace() {
        let copy = Copied::new();
        stamp(&copy.data.database_path(), RESTORED_MS, None, None).expect("stamp the restore");
        assert_eq!(copy.state().0, None);
        let storage = copy.open();
        for (now, retired) in [
            (RESTORED_MS, 0),
            (RESTORED_MS + 7 * DAY_MS - 1, 0),
            (RESTORED_MS + 7 * DAY_MS, 1),
        ] {
            let page = loop {
                let page = storage
                    .retire_blob_page(owner(), DeletionExclusion::default(), None, now)
                    .await
                    .expect("retirement");
                if page != BlobRetirement::Checking {
                    break page;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(
                page,
                BlobRetirement::Page {
                    retired,
                    next: None
                },
                "{now}"
            );
        }
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn database_only_restore_drops_pending_blob_deletions() {
        let copy = Copied::new();
        stamp(&copy.data.database_path(), RESTORED_MS, None, None).expect("stamp the restore");
        assert!(!copy.state().1);
        let storage = copy.open();
        let outcome = submit_blob_delete(&storage, owner(), copy.intent, RESTORED_MS)
            .expect("submit the restored deletion")
            .wait()
            .expect("deletion outcome");
        assert_eq!(outcome, BlobDeleteOutcome::AlreadyDone);
        assert!(copy.disk.get(&copy.retired).is_ok(), "the file stays");

        // It is now an object that nothing registers, and is adopted like any other.
        let mut pass = BlobAdoptionPass::default();
        let outcomes = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut outcomes = Vec::new();
            loop {
                match storage
                    .adopt_blob_step(owner(), &mut pass, RESTORED_MS)
                    .await
                    .expect("adoption step")
                {
                    BlobAdoption::Page { .. } => {}
                    BlobAdoption::Checking => tokio::task::yield_now().await,
                    BlobAdoption::Object(outcome) => outcomes.push(outcome),
                    BlobAdoption::Complete { .. } => return outcomes,
                }
            }
        })
        .await
        .expect("adoption completes on the restored copy");
        assert_eq!(outcomes, [BlobAdoptionOutcome::Adopted]);
        storage.close().await.expect("close invented storage");
    }

    #[tokio::test]
    async fn a_check_never_survives_restore() {
        let copy = Copied::new();
        let before = copy.open();
        let checked = before
            .replay_pending_blob_page(owner(), 0, copy.intent, RESTORED_MS)
            .await
            .expect("start the pre-restore observation");
        assert!(checked.checking);
        assert!(copy.state().1);
        assert!(copy.disk.get(&copy.retired).is_ok());
        before.close().await.expect("close the original storage");
        stamp(&copy.data.database_path(), RESTORED_MS, None, None)
            .expect("stamp the restored database");

        let after = copy.open();
        let page = loop {
            let page = after
                .replay_pending_blob_page(owner(), 0, copy.intent, RESTORED_MS)
                .await
                .expect("replay from the restored snapshot");
            if !page.checking {
                break page;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!((page.scanned, page.settled, page.next), (0, 0, None));
        assert!(!page.incomplete);
        assert!(!copy.state().1);
        assert_eq!(copy.state().0, None);
        assert!(copy.disk.get(&copy.retired).is_ok());
        after.close().await.expect("close restored storage");
    }

    #[test]
    fn full_restore_keeps_marks_and_pending_blob_deletions() {
        let copy = Copied::new();
        let text = copy.marked.to_string();
        // What a full restore checks its registrations against.
        let files = [Entry {
            name: "blobs/sha256/invented",
            size: MARKED.len() as u64,
            sha256: &text,
        }];
        stamp(&copy.data.database_path(), RESTORED_MS, Some(&files), None)
            .expect("stamp the restore");
        assert_eq!(copy.state(), (Some(MARKED_MS), true));
    }
}

#[cfg(test)]
mod dispatch_origin_tests {
    use super::*;

    #[test]
    fn restore_stamp_commits_the_pair_with_lineage_or_rolls_it_all_back() {
        let (temp, data) = crate::sqlite::test_data();
        orch_core::test_support::assert_hermetic(temp.path());
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
            .expect("open a synthetic staged database");
        migrate(&data, &mut conn).expect("initialize the synthetic database");
        conn.execute_batch(
            "INSERT INTO daemon_config VALUES('dispatch', 'on', 1);
             CREATE TRIGGER refuse_restore_reason BEFORE INSERT ON daemon_config
             WHEN NEW.key = 'dispatch-reason' BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;",
        )
        .expect("seed a switch and a restore failure");
        let rows = |conn: &Connection| {
            conn.prepare("SELECT key, value, revision FROM daemon_config ORDER BY key")
                .expect("prepare raw state readback")
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })
                .expect("read all daemon settings")
                .collect::<rusqlite::Result<Vec<_>>>()
                .expect("decode all daemon settings")
        };
        let before = rows(&conn);
        drop(conn);
        let path = data.database_path();
        let error = stamp(&path, 1, None, None).expect_err("the origin write must fail");
        assert!(error.to_string().contains("synthetic failure"), "{error}");
        let conn = Connection::open(&path).expect("reopen after rollback");
        assert_eq!(rows(&conn), before);
        conn.execute_batch("DROP TRIGGER refuse_restore_reason")
            .expect("remove synthetic failure");
        drop(conn);

        let (lineage, generation, _) = stamp(&path, 1, None, None).expect("stamp the restore");
        let conn = Connection::open(&path).expect("reopen the stamped database");
        let after = rows(&conn);
        assert_eq!(after.len(), before.len() + 2);
        for row in [
            ("dispatch".to_owned(), "off".to_owned(), 2),
            ("dispatch-reason".to_owned(), "restore".to_owned(), 1),
            ("generation".to_owned(), generation, 1),
            ("lineage".to_owned(), lineage, 2),
        ] {
            assert!(after.contains(&row), "{row:?}");
        }
    }
}
