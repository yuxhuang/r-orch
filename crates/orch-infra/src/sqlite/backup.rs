//! Switched-off T23 backup copy. `manifest.json` is published last, after every
//! payload is synced. A directory without a valid manifest is unfinished.
use super::{
    ConnectionHandle, ConnectionRole, DeletionExclusion, FailureSource, FailureState, FatalCause,
    Result, SqliteError, Synchronous,
    blob_delete::ObjectLock,
    classify,
    connection::{
        LiveIntegritySource, open_live_integrity_source,
        verify::{IntegrityFailure, IntegrityMode, check_integrity},
    },
    migrations::DiskSpace,
    open_connection,
    restore::is_generation,
    retry_message::RetryReader,
};
use crate::{
    blob::{BlobHash, MAX_BLOB_BYTES},
    data_dir::{
        DataDir,
        backup::{match_fixed, validate_produced_inventory},
        confined::{
            ConfinedDir, ConfinedError, EntryIdentity, FileAccess, OwnedDirRollback,
            identity_changed,
        },
    },
};
use jiff::Timestamp;
use nix::sys::stat::Mode;
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr,
    fs::File,
    io::{self, Read, Write},
    time::{Duration, Instant},
};

mod export;
pub(super) mod standalone;

pub(in crate::sqlite) use export::{Export, Exported, Settlement, export};
pub use export::{
    ExportBackup, ExportRefusal, ExportReport, ExportSubject, KEPT_NOTICE, NOTICE, Refused,
};
pub use standalone::{BackupRefusal, BackupRefused};

// Keep the inventory tied to the schema whose references it checks.
// Migration 012 is a version gate and 013 adds no blob references.
const SUPPORTED_SCHEMA: u32 = 13;
const MANIFEST: &str = "manifest.json";

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct BackupFile {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug)]
pub(super) struct BackupCopy {
    pub directory: String,
    pub schema_version: u32,
    pub files: Vec<BackupFile>,
}

/// The shape of the migration copy's manifest, listing every payload.
#[derive(Serialize)]
struct Manifest<'a> {
    kind: &'static str,
    schema_version: u32,
    files: &'a [BackupFile],
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum Phase {
    /// The attempt directory exists and is held.
    Created,
    SourcePinned,
    RetriesChecked,
    BeforeShards,
    BeforeBlobShard,
    BeforeBlobFile,
    /// Every payload is synced; the manifest is not published.
    Synced,
    /// The manifest is published and not yet read back.
    Published,
    /// An export's archive is staged and checked, and not yet linked.
    BeforeLink,
    /// The stop can no longer refuse the link, which is the next call.
    LinkAdmitted,
    /// An export's archive is linked at the name; its syncs have not run.
    Linked,
    CleanupManifestSync,
    CleanupParentSync,
    /// An export is about to ask for this step.
    Step(&'static str),
    /// The live source is about to be checked.
    LiveCheck,
}

#[cfg(test)]
type Probe = Box<dyn FnMut(Phase) -> io::Result<()>>;

#[cfg(test)]
thread_local! {
    pub(in crate::sqlite) static PROBE: std::cell::RefCell<Option<Probe>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(in crate::sqlite) type CopiedProbe = Box<dyn FnOnce(&Connection)>;

#[cfg(test)]
thread_local! {
    /// Runs once on the finished copy, before it is checked.
    pub(in crate::sqlite) static COPIED: std::cell::Cell<Option<CopiedProbe>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(in crate::sqlite) fn probe(phase: Phase) -> io::Result<()> {
    PROBE.with_borrow_mut(|probe| probe.as_mut().map_or(Ok(()), |probe| probe(phase)))
}

/// Call with the daemon's shared deletion exclusion and the generation of its
/// locked data directory. `generation` is the stored id: other text is refused
/// before anything is touched, and only its shape is checked here.
/// `project` comes from the authorized single-project owner.
/// Publishers must sync immutable objects before their
/// rows commit. Every unlink must respect the exclusion from before the read
/// snapshot until the copy finishes, including deferred deletion intents.
/// Daemon operations must also keep the private root and backup hierarchy
/// stable, which SQLite's fixed-name open and attempt cleanup rely on.
/// Repositories must be empty in 1.1. Success means the published manifest and
/// every file it names were read back. A returned failure cleans up this call's
/// own entries and reports any cleanup failure. Process exit can leave an
/// unfinished attempt for the owner.
pub(super) fn copy(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    project: &str,
    generation: &str,
) -> Result<BackupCopy> {
    copy_at(
        data,
        exclusion,
        project,
        generation,
        Timestamp::now(),
        #[cfg(test)]
        |_| {},
    )
}

fn copy_at(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    project: &str,
    generation: &str,
    at: Timestamp,
    #[cfg(test)] after_first_step: impl FnOnce(&StepResult),
) -> Result<BackupCopy> {
    // The id goes into the backup's name, so it is checked before anything.
    if !is_generation(generation) {
        return Err(refused("backup refused: the generation is not a stored id"));
    }
    copy_then(
        data,
        exclusion,
        generation,
        at,
        #[cfg(test)]
        after_first_step,
        Watch {
            project,
            admit: &mut |_| Ok(()),
            keeper: None,
            proceed: &|_| Ok(()),
            backups: None,
            standalone_space: None,
        },
        |_, copy| Ok(copy),
    )
}

/// What a caller of [`copy_then`] adds to the copy.
struct Watch<'a> {
    /// The owner-bound project expected in the source catalogue.
    project: &'a str,
    /// Runs inside the copy's snapshot, before the first page is copied.
    admit: &'a mut dyn FnMut(&Connection) -> Result<()>,
    /// The owner connection and its shared failure state, supplied together.
    /// With them the source is CHECK-capable and is told of the damage that the
    /// live source itself shows (R140). The caller must retain its stop permit
    /// until the attempt settles.
    keeper: Option<(&'a ConnectionHandle<'a>, &'a FailureState)>,
    /// Given each step before it starts. An error ends the attempt there: the
    /// owner's stop has begun (R139).
    proceed: &'a dyn Fn(&'static str) -> io::Result<()>,
    /// Export already holds the directory whose space it measures.
    backups: Option<&'a ConfinedDir>,
    /// Only standalone backup measures the data filesystem at both copy cuts.
    standalone_space: Option<&'a mut dyn FnMut() -> io::Result<DiskSpace>>,
}

enum Source<'a> {
    Legacy(ConnectionHandle<'a>),
    Live(LiveIntegritySource<'a>),
}

impl Source<'_> {
    fn pin(&mut self) -> Result<rusqlite::Transaction<'_>> {
        match self {
            Self::Live(source) => source.pin(),
            Self::Legacy(source) => {
                let snapshot = source.transaction()?;
                snapshot.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
                Ok(snapshot)
            }
        }
    }
}

/// Make the copy and hand it to `then` while its directory is still held, so
/// that `then` can remove it. The source connection and the deletion hold are
/// released first: the copy shares no file with the live state. The directory's
/// name is the time, `-g` and `label`.
fn copy_then<T>(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    label: &str,
    at: Timestamp,
    #[cfg(test)] after_first_step: impl FnOnce(&StepResult),
    watch: Watch<'_>,
    then: impl FnOnce(&Attempt<'_>, BackupCopy) -> Result<T>,
) -> Result<T> {
    let Watch {
        project,
        admit,
        keeper,
        proceed,
        backups,
        mut standalone_space,
    } = watch;
    // Only the source's own errors are reported: the latch is about live data.
    let live = |error: SqliteError| {
        if let Some((_, state)) = keeper {
            state.observe(FailureSource::Tool, &error);
        }
        error
    };
    proceed("waiting for blob deletion")?;
    // The caller's handle and the lock of the directory's objects (issue 135).
    let hold = (exclusion.hold(), ObjectLock::hold_of(data).map_err(live)?);
    proceed("opening the source")?;
    let mut source = match keeper {
        Some((keeper, _)) => Source::Live(open_live_integrity_source(data, keeper).map_err(live)?),
        None => Source::Legacy(
            open_connection(data, ConnectionRole::Reader, Synchronous::Normal).map_err(live)?,
        ),
    };
    proceed("creating the backup")?;
    match_fixed(&data.root().open_dir("repos")?, &[])
        .map_err(|error| refused(format!("expected empty 1.1 repositories: {error}")))?;

    let name = format!("{}-g{label}", at.strftime("%Y%m%dT%H%M%S%.9fZ"));
    let opened;
    let backups = match backups {
        Some(held) => held,
        None => {
            opened = data.root().open_dir("backups")?;
            &opened
        }
    };
    let mut attempt = None;
    let result = (|| -> Result<BackupCopy> {
        let early_output = if standalone_space.is_none() {
            Some(open_destination(data, backups, &name, &mut attempt, false)?)
        } else {
            None
        };
        let (dest, database_identity) = {
            let sql = |error: rusqlite::Error| live(error.into());
            proceed("pinning the source")?;
            let snapshot = source.pin().map_err(live)?;
            #[cfg(test)]
            probe(Phase::SourcePinned)?;
            // A whole-file copy requires a single project. Check the expected
            // catalogue entry before reading or disclosing any retry key.
            let bound = snapshot
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM projects WHERE project_id=?1 AND id=?1)
                       AND NOT EXISTS(SELECT 1 FROM projects WHERE project_id<>?1 OR id<>?1)",
                    [project],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql)?;
            if !bound {
                return Err(SqliteError::BackupProject);
            }
            if let Some((_, shared)) = keeper {
                proceed("checking the source")?;
                verify_live(&snapshot, shared)?;
            }
            proceed("checking the stored retries")?;
            RetryReader::check_copy_complete(&snapshot, project).map_err(live)?;
            #[cfg(test)]
            probe(Phase::RetriesChecked)?;
            proceed("measuring the space")?;
            admit(&snapshot).map_err(live)?;
            let (mut dest, database_identity) = match early_output {
                Some(output) => output,
                None => {
                    let bytes = standalone::size(&snapshot).map_err(live)?;
                    if let Some(measure) = standalone_space.as_mut() {
                        standalone::admit(measure(), bytes)?;
                    }
                    proceed("creating the backup output")?;
                    standalone::check_parent(data, backups)?;
                    open_destination(data, backups, &name, &mut attempt, true)?
                }
            };
            // Either participant can account for a backup API error. Only an
            // independent read of the live snapshot can justify a latch here.
            let api_error = |error: rusqlite::Error| {
                let error = SqliteError::from(error);
                if let Some((_, shared)) = keeper
                    && classify(&error).is_fatal()
                {
                    let _ = verify_live(&snapshot, shared);
                }
                error
            };
            proceed("copying the database")?;
            #[cfg(test)]
            backup_api_test_fault(BackupApiPhase::Init).map_err(api_error)?;
            {
                let backup = Backup::new(&snapshot, &mut dest).map_err(api_error)?;
                let deadline = Instant::now() + Duration::from_secs(5);
                #[cfg(test)]
                backup_api_test_fault(BackupApiPhase::Step).map_err(api_error)?;
                let mut step = backup.step(128).map_err(api_error)?;
                #[cfg(test)]
                after_first_step(&step);
                loop {
                    match step {
                        StepResult::Done => break,
                        StepResult::More => (),
                        StepResult::Busy | StepResult::Locked if Instant::now() < deadline => {
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        StepResult::Busy | StepResult::Locked => {
                            return Err(refused("online copy stayed busy for 5 seconds"));
                        }
                        _ => return Err(refused("unknown online copy result")),
                    }
                    proceed("copying the database")?;
                    step = backup.step(128).map_err(api_error)?;
                }
            }
            (dest, database_identity)
        };
        let attempt = attempt
            .as_mut()
            .ok_or_else(|| refused("backup directory not created"))?;
        proceed("finishing the copy")?;
        let journal: String = dest.query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))?;
        if journal != "delete" {
            return Err(refused("copy requires a standalone database"));
        }
        let schema_version = dest.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if schema_version != SUPPORTED_SCHEMA {
            return Err(refused("copy has an unsupported schema"));
        }
        #[cfg(test)]
        if let Some(damage) = COPIED.take() {
            damage(&dest);
        }
        proceed("checking the copy")?;
        if !quick_check(&dest)? {
            return Err(refused("SQLite copy failed quick_check"));
        }

        let mut files = copy_blobs(&dest, data.root(), attempt, proceed)?;
        proceed("hashing the database")?;
        dest.close().map_err(|(_, error)| error)?;
        attempt.create_dir(0, "repos")?;

        let dir = &attempt.root;
        match_fixed(dir, &["blobs", "orch.db", "repos"])
            .map_err(|error| refused(format!("unexpected entry beside SQLite copy: {error}")))?;
        let mut database = dir.open_file("orch.db", FileAccess::Untrusted)?;
        if EntryIdentity::of(&database)? != database_identity {
            return Err(identity_changed("orch.db".as_ref()).into());
        }
        database.sync_all()?;
        let (size, hash) = transfer(&mut database, &mut io::sink())?;
        drop(database);
        files.push(BackupFile {
            name: "orch.db".into(),
            size,
            sha256: hash.to_string(),
        });
        proceed("syncing the backup")?;
        dir.sync()?;
        backups.sync()?;
        #[cfg(test)]
        probe(Phase::Synced)?;
        if standalone_space.is_none() {
            proceed("publishing the backup")?;
        }
        let manifest = serde_json::to_vec(&Manifest {
            kind: "full",
            schema_version,
            files: &files,
        })
        .map_err(io::Error::other)?;
        if let Some(measure) = standalone_space.as_mut() {
            proceed("measuring room for the manifest")?;
            standalone::admit(measure(), manifest.len() as u64)?;
            proceed("publishing the backup")?;
            standalone::check_parent(data, backups)?;
        }
        attempt.publish_manifest(&manifest)?;
        #[cfg(test)]
        probe(Phase::Published)?;
        proceed("reading the backup back")?;
        if standalone_space.is_some() {
            standalone::check_parent(data, backups)?;
        }
        verify_published(attempt, &manifest, &files)?;
        Ok(BackupCopy {
            directory: name.clone(),
            schema_version,
            files,
        })
    })();
    let copy = match result {
        Ok(copy) => copy,
        Err(operation) => {
            return Err(match &attempt {
                Some(attempt) => abandon(attempt, operation),
                None => operation,
            });
        }
    };
    let attempt = attempt.ok_or_else(|| refused("backup directory not created"))?;
    drop(source);
    drop(hold);
    then(&attempt, copy)
}

fn open_destination<'a>(
    data: &DataDir,
    backups: &'a ConfinedDir,
    name: &'a str,
    attempt: &mut Option<Attempt<'a>>,
    require_mount: bool,
) -> Result<(Connection, EntryIdentity)> {
    let attempt = attempt.insert(Attempt::new(backups, name)?);
    #[cfg(test)]
    probe(Phase::Created)?;
    if require_mount {
        standalone::check_parent(data, backups)?;
    }
    attempt.check_root()?;
    let (database, identity) = attempt.create_file(0, "orch.db")?;
    drop(database);
    // SQLite opens the fixed, precreated file, as in the migration backup.
    data.root().check_held_dir("backups".as_ref(), backups)?;
    let path = data
        .database_path()
        .with_file_name("backups")
        .join(name)
        .join("orch.db");
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    Ok((connection, identity))
}

fn measure_space(dir: &ConfinedDir) -> io::Result<DiskSpace> {
    // fsblkcnt_t is 32 bits on macOS and 64 bits on Linux.
    fn bytes(blocks: impl Into<u64>, block: u64) -> io::Result<u64> {
        blocks
            .into()
            .checked_mul(block)
            .ok_or_else(|| io::Error::other("the filesystem size overflows"))
    }
    let stat = nix::sys::statvfs::fstatvfs(dir)?;
    let block = stat.fragment_size();
    Ok(DiskSpace {
        available: bytes(stat.blocks_available(), block)?,
        total: bytes(stat.blocks(), block)?,
    })
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackupApiPhase {
    Init,
    Step,
}

#[cfg(test)]
thread_local! {
    static BACKUP_API_FAULT: std::cell::Cell<Option<BackupApiPhase>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn backup_api_test_fault(phase: BackupApiPhase) -> rusqlite::Result<()> {
    if BACKUP_API_FAULT.get() == Some(phase) {
        BACKUP_API_FAULT.set(None);
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
            None,
        ));
    }
    Ok(())
}

/// True where `quick_check` answers with its one row, "ok".
fn quick_check(db: &Connection) -> rusqlite::Result<bool> {
    let mut check = db.prepare("PRAGMA quick_check")?;
    let mut rows = check.query([])?;
    let ok = rows
        .next()?
        .is_some_and(|r| r.get_ref(0).ok() == Some(rusqlite::types::ValueRef::Text(b"ok")));
    Ok(ok && rows.next()?.is_none())
}

fn verify_live(source: &Connection, state: &FailureState) -> Result<()> {
    #[cfg(test)]
    probe(Phase::LiveCheck)?;
    check_integrity(source, IntegrityMode::Quick)
        .map_err(|failure| live_integrity_error(state, failure))
}

fn live_integrity_error(state: &FailureState, failure: IntegrityFailure) -> SqliteError {
    match failure {
        IntegrityFailure::Unhealthy => {
            state.latch(FailureSource::Tool, FatalCause::SqliteCorrupt);
            refused("live SQLite source failed quick_check")
        }
        IntegrityFailure::Incomplete(Some(code)) => {
            let error = SqliteError::from(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(code),
                None,
            ));
            state.observe(FailureSource::Tool, &error);
            error
        }
        IntegrityFailure::Incomplete(None) => refused("live SQLite quick_check did not complete"),
        IntegrityFailure::ReadOnly => refused("live SQLite quick_check requires CHECK support"),
    }
}

/// A failed attempt whose directory may remain. It holds the failure itself, so
/// that its type survives. A child's failed rollback does not make one: it is
/// settled by the removal of the whole attempt.
#[derive(Debug, thiserror::Error)]
#[error("{operation}; cleanup of {name} failed: {cleanup}")]
struct Uncleared {
    operation: Box<SqliteError>,
    name: String,
    cleanup: ConfinedError,
}

fn uncleared(operation: SqliteError, name: &str, cleanup: ConfinedError) -> SqliteError {
    io::Error::other(Uncleared {
        operation: Box::new(operation),
        name: name.into(),
        cleanup,
    })
    .into()
}

/// The attempt's own directory was not made. Where its rollback is unproven, it
/// may remain.
fn unmade(name: &str, error: ConfinedError) -> SqliteError {
    let ConfinedError::Io(error) = error else {
        return error.into();
    };
    match error.downcast::<OwnedDirRollback>() {
        Ok(rollback) => uncleared(rollback.operation.into(), name, rollback.cleanup),
        Err(error) => ConfinedError::Io(error).into(),
    }
}

/// Remove a failed attempt's own entries, and say so if that fails too.
fn abandon(attempt: &Attempt<'_>, operation: SqliteError) -> SqliteError {
    match attempt.discard() {
        Ok(()) => operation,
        Err(cleanup) => uncleared(operation, attempt.name, cleanup),
    }
}

/// Read the finished attempt back through new descriptors. The manifest must be
/// the bytes published, the tree exactly the files it lists, and the name still
/// this attempt's.
fn verify_published(attempt: &Attempt<'_>, manifest: &[u8], files: &[BackupFile]) -> Result<()> {
    let root = attempt.parent.open_dir(attempt.name)?;
    root.check_same_dir(&attempt.root)?;
    let mut read = Vec::new();
    root.open_file(MANIFEST, FileAccess::Untrusted)?
        .take(manifest.len() as u64 + 1)
        .read_to_end(&mut read)?;
    if read != manifest {
        return Err(refused("published manifest does not match the copy"));
    }
    validate_produced_inventory(&root, files.iter().map(|file| file.name.as_str()))
        .map_err(|error| refused(error.to_string()))?;
    for file in files {
        // These names came from this copy, and the observed inventory matched.
        let input = if let Some((first, mut rest)) = file.name.split_once('/') {
            let mut parent = root.open_dir(first)?;
            while let Some((dir, tail)) = rest.split_once('/') {
                (parent, rest) = (parent.open_dir(dir)?, tail);
            }
            parent.open_file(rest, FileAccess::Untrusted)?
        } else {
            root.open_file(&file.name, FileAccess::Untrusted)?
        };
        let (size, hash) = transfer(&mut input.take(file.size + 1), &mut io::sink())?;
        if size != file.size || hash.to_string() != file.sha256 {
            return Err(refused(format!("{} failed readback", file.name)));
        }
    }
    attempt.check_entries()?;
    Ok(())
}

struct RecordedDir {
    parent: usize,
    name: String,
    identity: EntryIdentity,
    children: std::collections::BTreeMap<String, usize>,
    files: Vec<RecordedFile>,
}

struct RecordedFile {
    name: String,
    identity: EntryIdentity,
}

/// Hold the attempt root and reopen only the verified directory path in use.
/// Children are recorded after parents so cleanup can work in reverse order.
struct Attempt<'a> {
    parent: &'a ConfinedDir,
    name: &'a str,
    root: ConfinedDir,
    dirs: Vec<RecordedDir>,
    manifest: Option<EntryIdentity>,
}

impl<'a> Attempt<'a> {
    fn new(parent: &'a ConfinedDir, name: &'a str) -> Result<Self> {
        let (root, identity) = parent
            .create_dir_owned(name)
            .map_err(|error| unmade(name, error))?;
        Ok(Self {
            parent,
            name,
            root,
            dirs: vec![RecordedDir {
                parent: 0,
                name: name.into(),
                identity,
                children: Default::default(),
                files: Vec::new(),
            }],
            manifest: None,
        })
    }

    fn create_dir(&mut self, parent: usize, name: &str) -> Result<usize> {
        let (_, identity) = self.with_dir(parent, |dir| dir.create_dir_owned(name))?;
        let index = self.dirs.len();
        self.dirs.push(RecordedDir {
            parent,
            name: name.into(),
            identity,
            children: Default::default(),
            files: Vec::new(),
        });
        self.dirs[parent].children.insert(name.into(), index);
        Ok(index)
    }

    fn shard(&mut self, parent: usize, name: &str) -> Result<usize> {
        match self.dirs[parent].children.get(name) {
            Some(&index) => Ok(index),
            None => self.create_dir(parent, name),
        }
    }

    fn create_file(&mut self, parent: usize, name: &str) -> Result<(File, EntryIdentity)> {
        const MODE: Mode = Mode::S_IRUSR.union(Mode::S_IWUSR);
        let file = self.with_dir(parent, |dir| dir.create_held_file(name.as_ref(), MODE))?;
        let identity = EntryIdentity::of(&file)?;
        self.dirs[parent].files.push(RecordedFile {
            name: name.into(),
            identity,
        });
        ConfinedDir::set_file_mode(&file, MODE)?;
        Ok((file, identity))
    }

    fn publish_manifest(&mut self, bytes: &[u8]) -> Result<()> {
        self.check_entries()?;
        let name = OsStr::new(MANIFEST);
        let staged = self
            .root
            .stage_publication(bytes, Mode::S_IRUSR | Mode::S_IWUSR)?;
        let identity = EntryIdentity::of(&staged)?;
        self.root.link_publication(&staged, name)?;
        self.manifest = Some(identity);
        drop(staged);
        self.root.sync_publication(bytes)?;
        Ok(())
    }

    fn check_root(&self) -> std::result::Result<(), ConfinedError> {
        self.parent.check_held_dir(self.name.as_ref(), &self.root)
    }

    fn with_dir<T>(
        &self,
        index: usize,
        use_dir: impl FnOnce(&ConfinedDir) -> std::result::Result<T, ConfinedError>,
    ) -> std::result::Result<T, ConfinedError> {
        let dir = self.open_dir(index)?;
        use_dir(dir.as_ref().unwrap_or(&self.root))
    }

    fn open_dir(&self, index: usize) -> std::result::Result<Option<ConfinedDir>, ConfinedError> {
        if index == 0 {
            self.check_root()?;
            return Ok(None);
        }
        let entry = &self.dirs[index];
        let parent = self.open_dir(entry.parent)?;
        parent
            .as_ref()
            .unwrap_or(&self.root)
            .open_recorded_dir(entry.name.as_ref(), entry.identity)
            .map(Some)
    }

    fn check_entries(&self) -> std::result::Result<(), ConfinedError> {
        for (index, entry) in self.dirs.iter().enumerate() {
            self.with_dir(index, |dir| {
                for file in &entry.files {
                    dir.check_recorded_entry(file.name.as_ref(), file.identity)?;
                }
                Ok(())
            })?;
        }
        if let Some(manifest) = self.manifest {
            self.root
                .check_recorded_entry(MANIFEST.as_ref(), manifest)?;
        }
        Ok(())
    }

    fn discard(&self) -> std::result::Result<(), ConfinedError> {
        self.check_root()?;
        // Invalidate our publication before removing any payloads. If its
        // absence cannot be established, keep the payloads with it.
        let mut failure = None;
        let mut manifest_sync = None;
        if let Some(manifest) = self.manifest {
            let name = OsStr::new(MANIFEST);
            if !self.root.remove_recorded_file(name, manifest)? {
                failure = Some(identity_changed(name));
            }
            manifest_sync = self.sync_after_manifest_removal().err();
        }
        for (index, entry) in self.dirs.iter().enumerate().rev() {
            let result = self.with_dir(index, |dir| {
                for file in entry.files.iter().rev() {
                    let name = file.name.as_ref();
                    match dir.remove_recorded_file(name, file.identity) {
                        Ok(true) => (),
                        Ok(false) => {
                            failure.get_or_insert_with(|| identity_changed(name));
                        }
                        Err(error) => {
                            failure.get_or_insert(error);
                        }
                    }
                }
                Ok(())
            });
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
            if index != 0 {
                let removed = self.with_dir(entry.parent, |dir| {
                    dir.remove_recorded_dir(entry.name.as_ref(), entry.identity)
                });
                if let Err(error) = removed {
                    failure.get_or_insert(error);
                }
            }
        }
        let final_sync = match self.parent.remove_held_dir(self.name.as_ref(), &self.root) {
            Ok(()) => {
                let sync = || -> std::result::Result<(), ConfinedError> {
                    #[cfg(test)]
                    probe(Phase::CleanupParentSync)?;
                    self.parent.sync()
                };
                sync().err().map(|error| ("sync backups directory", error))
            }
            Err(error) => {
                failure.get_or_insert(error);
                self.root
                    .sync()
                    .err()
                    .map(|error| ("sync remaining attempt", error))
            }
        };
        let diagnostics = [
            manifest_sync.map(|error| ("sync after manifest removal", error)),
            failure.map(|error| ("remove owned entries", error)),
            final_sync,
        ]
        .into_iter()
        .flatten()
        .map(|(step, error)| format!("{step}: {error}"))
        .collect::<Vec<_>>();
        if diagnostics.is_empty() {
            Ok(())
        } else {
            Err(io::Error::other(diagnostics.join("; ")).into())
        }
    }

    fn sync_after_manifest_removal(&self) -> std::result::Result<(), ConfinedError> {
        #[cfg(test)]
        probe(Phase::CleanupManifestSync)?;
        self.root.sync()
    }
}

/// The snapshot keeps its whole blob table, including registrations awaiting
/// sweep. Check that physical references also have matching project rows.
/// Projection hashes (such as a run's whole prompt hash) are not objects.
fn check_blob_references(db: &Connection) -> Result<()> {
    let dangling: bool = db.query_row(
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
        |row| row.get(0),
    )?;
    if dangling {
        return Err(refused("blob reference has no matching registration"));
    }
    Ok(())
}

fn copy_blobs(
    db: &Connection,
    source: &ConfinedDir,
    dest: &mut Attempt<'_>,
    proceed: &dyn Fn(&'static str) -> io::Result<()>,
) -> Result<Vec<BackupFile>> {
    proceed("checking the blob references")?;
    check_blob_references(db)?;
    let source = source.open_dir("blobs")?.open_dir("sha256")?;
    let blobs = dest.create_dir(0, "blobs")?;
    #[cfg(test)]
    probe(Phase::BeforeShards)?;
    let hashes = dest.create_dir(blobs, "sha256")?;
    let mut statement = db.prepare(
        "SELECT sha256, min(size), max(size), min(storage_location)='disk' AND max(storage_location)='disk'
         FROM blobs GROUP BY sha256 ORDER BY sha256 COLLATE BINARY",
    )?;
    let mut rows = statement.query([])?;
    let mut files = Vec::new();
    while let Some(row) = rows.next()? {
        proceed("copying a blob")?;
        let hash: BlobHash = row
            .get::<_, String>(0)?
            .parse()
            .map_err(|_| refused("invalid hash in blob registration"))?;
        let size: i64 = row.get(1)?;
        if !(0..=MAX_BLOB_BYTES as i64).contains(&size)
            || row.get::<_, i64>(2)? != size
            || !row.get::<_, bool>(3)?
        {
            return Err(refused("invalid or inconsistent blob registration"));
        }
        let size = size as u64;
        let name = hash.to_string();
        let (ab, cd) = (&name[..2], &name[2..4]);
        let input = source
            .open_dir(ab)?
            .open_dir(cd)?
            .open_file(&name, FileAccess::Read)?;
        #[cfg(test)]
        probe(Phase::BeforeBlobShard)?;
        let first = dest.shard(hashes, ab)?;
        let shard = dest.shard(first, cd)?;
        #[cfg(test)]
        probe(Phase::BeforeBlobFile)?;
        let (mut output, _) = dest.create_file(shard, &name)?;
        let (seen, copied_hash) = transfer(&mut input.take(size + 1), &mut output)?;
        if seen != size || copied_hash != hash {
            return Err(refused(format!(
                "blob {hash} disagrees with its registration"
            )));
        }
        output.sync_all()?;
        drop(output);
        dest.with_dir(shard, ConfinedDir::sync)?;
        files.push(BackupFile {
            name: format!("blobs/sha256/{ab}/{cd}/{name}"),
            size,
            sha256: name,
        });
    }
    Ok(files)
}

fn refused(message: impl Into<String>) -> SqliteError {
    io::Error::other(message.into()).into()
}

fn transfer(input: &mut impl Read, output: &mut impl Write) -> io::Result<(u64, BlobHash)> {
    let mut window = [0; 64 * 1024];
    let mut digest = Sha256::new();
    let mut size = 0;
    loop {
        let n = match input.read(&mut window) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            return Ok((size, BlobHash::from_digest(digest.finalize().into())));
        }
        output.write_all(&window[..n])?;
        digest.update(&window[..n]);
        size += n as u64;
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[test]
fn backup_refuses_unqualified_schemas_without_publishing() {
    use crate::data_dir::{Holder, LockKind};
    use crate::sqlite::migrations::{SHIPPED_STEPS, apply_migrations};

    for version in [12_usize, 14] {
        let temp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &temp.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "test".into(),
            },
        )
        .unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        apply_migrations(
            &data,
            &mut writer,
            &SHIPPED_STEPS[..version.min(SHIPPED_STEPS.len())],
            DiskSpace::read(&data).unwrap(),
        )
        .unwrap();
        writer
            .execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .unwrap();
        if version > SHIPPED_STEPS.len() {
            writer
                .pragma_update(None, "user_version", version as u32)
                .unwrap();
        }
        drop(writer);

        let error = copy(
            &data,
            &DeletionExclusion::default(),
            "p",
            "synthetic-generation1",
        )
        .unwrap_err();
        if version == 14 {
            assert!(matches!(
                error,
                SqliteError::NewerSchema {
                    database: 14,
                    binary: 13
                }
            ));
        } else {
            assert!(matches!(
                error,
                SqliteError::Io(error) if error.to_string() == "copy has an unsupported schema"
            ));
        }
        let backups = data.database_path().with_file_name("backups");
        assert_eq!(std::fs::read_dir(backups).unwrap().count(), 0);
    }
}
