//! Switched-off R80 caller: a temporary R75 backup, packed into a directory the
//! owner chose. `orch db export` and the daemon adapter come later (T23).
use super::{BackupCopy, Uncleared, Watch, abandon, copy_then, measure_space, refused};
use crate::{
    blob::BlobHash,
    data_dir::{
        DataDir, DataDirError,
        backup::restore::manifest::{
            admission::{OverLimit, check_export, floor},
            archive::pack::{Publication, Step, UnsupportedLink, pack},
        },
        confined::{ConfinedDir, ConfinedError},
        destination::{Destination, DestinationFault},
    },
    sqlite::{
        ConnectionHandle, DeletionExclusion, FailureState, SqliteError,
        migrations::DiskSpace,
        restore::is_generation,
        verify::{CopyRefused, CopyWalks, check_copy},
    },
};
use jiff::Timestamp;
use rusqlite::Connection;
use std::{cell::RefCell, fmt, io};

/// R80's one-line notice.
pub const NOTICE: &str = "note: the export holds private project data, including historical \
machine details (paths, process ids, boot ids); anyone who can read the file can read them";

/// Said beside a confirmed publication on a filesystem of unproven durability.
pub const KEPT_NOTICE: &str = "note: the archive was written and the temporary backup was kept \
    because the destination's durability is unproven";
const UNCONFIRMED_NOTICE: &str =
    "note: the archive may have been written and the temporary backup was kept";

/// A filesystem that must hold both copies above its floor (R85).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportSubject {
    Destination,
    DataDirectory,
    Backups,
    Workspaces,
}

impl fmt::Display for ExportSubject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Destination => "destination",
            Self::DataDirectory => "data directory",
            Self::Backups => "backups directory",
            Self::Workspaces => "workspaces",
        })
    }
}

/// Why this attempt put nothing at the name. No variant carries a path or a raw
/// error; those go to the daemon's log.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExportRefusal {
    #[error("export refused: only the owner may export")]
    NotOwner,
    #[error("export refused: another backup or export is in progress")]
    Busy,
    #[error("export refused: the daemon is stopping")]
    Sealed,
    #[error("export stopped before settlement")]
    Stopped,
    #[error("export refused: storage is unavailable")]
    Unavailable,
    #[error("export refused: the generation is not a stored id")]
    Generation,
    #[error("export refused: the source does not belong to a single bound project")]
    Project,
    #[error("export refused: retry completeness failed ({check}) for {}", .task.as_deref().unwrap_or("task unidentifiable"))]
    Naming {
        task: Option<String>,
        check: &'static str,
    },
    #[error("export refused: the stored record of {} failed {check}", .task.as_deref().unwrap_or("an unnamed task"))]
    Record {
        task: Option<String>,
        check: &'static str,
    },
    #[error(transparent)]
    Destination(#[from] DestinationFault),
    #[error(
        "export refused: the {subject} needs {needed} bytes free, the floor included, and has {free}"
    )]
    Space {
        subject: ExportSubject,
        needed: u64,
        free: u64,
    },
    #[error(
        "export refused: the {subject} reports no filesystem capacity, so its free space cannot be \
         checked"
    )]
    Unmeasured { subject: ExportSubject },
    #[error(transparent)]
    TooLarge(OverLimit),
    #[error("export refused: the export failed")]
    Failed,
}

/// A refused export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub why: ExportRefusal,
    /// True also when no backup was made. Only then may the change be reported
    /// as not executed (R51).
    pub backup_removed: bool,
    /// Generated backup directory name when removal could not be proven.
    pub backup_name: Option<String>,
}

/// A complete archive stands at the name, or may: `backup` says which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportReport {
    pub bytes: u64,
    pub manifest_sha256: BlobHash,
    pub backup: ExportBackup,
}

impl ExportReport {
    /// The one sentence owed when the backup is kept.
    pub fn notice(&self) -> Option<&'static str> {
        match self.backup {
            ExportBackup::Retained { .. } => Some(KEPT_NOTICE),
            ExportBackup::PublicationUnconfirmed { .. } => Some(UNCONFIRMED_NOTICE),
            ExportBackup::Removed | ExportBackup::CleanupFailed { .. } => None,
        }
    }
}

/// The temporary backup afterwards, including whether publication was confirmed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExportBackup {
    Removed,
    CleanupFailed { name: String },
    Retained { name: String },
    PublicationUnconfirmed { name: String },
}

/// A complete archive stands at the name, or may: `settlement` says which.
#[derive(Debug)]
#[must_use]
pub(in crate::sqlite) struct Exported {
    pub bytes: u64,
    pub manifest_digest: BlobHash,
    pub settlement: Settlement,
}

#[derive(Debug)]
pub(in crate::sqlite) enum Settlement {
    /// The archive is durable and the temporary backup is gone.
    Complete,
    /// The archive is durable. Removing the temporary backup failed, so some or
    /// all of `backups/<directory>` may remain.
    BackupLeft {
        directory: String,
        cleanup: ConfinedError,
    },
    /// The archive may not be durable at the name. `backups/<directory>` is kept.
    Unconfirmed {
        directory: String,
        publication: ConfinedError,
    },
    /// The destination's filesystem does not prove a synced file durable.
    /// `backups/<directory>` is kept beside the archive.
    Unproven { directory: String },
}

/// A refusal with the error behind it, which is for the daemon's log.
#[derive(Debug)]
pub(in crate::sqlite) struct Stopped {
    pub why: ExportRefusal,
    pub backup_removed: bool,
    pub backup_name: Option<String>,
    pub detail: Option<Box<SqliteError>>,
}

impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.detail {
            Some(detail) => detail.fmt(f),
            None => self.why.fmt(f),
        }
    }
}

/// What one export works on. `data`, `exclusion` and `generation`, and the
/// stability of the backup hierarchy, are as for [`super::copy`]; the caller
/// owns the owner's authority. `generation` is the stored id.
pub(in crate::sqlite) struct Export<'a> {
    pub data: &'a DataDir,
    pub project: &'a str,
    pub state: &'a FailureState,
    pub exclusion: &'a DeletionExclusion,
    pub generation: &'a str,
    pub workspaces: &'a ConfinedDir,
    pub destination: &'a Destination,
    /// Holds the WAL from before the live source opens until settlement.
    pub keeper: &'a ConnectionHandle<'a>,
    /// Given each step before it starts, and refuses it once the owner's stop
    /// has begun (R139). The last one before publication is the link's: once it
    /// is admitted, the stop no longer keeps the archive from the name.
    pub proceed: &'a dyn Fn(&'static str) -> io::Result<()>,
    /// Told each step after the link, which no stop refuses.
    pub settling: &'a dyn Fn(&'static str),
}

/// Give `notify` the notice, then write the project's archive. An error means
/// this call put nothing at the name. Process exit can leave the backup, whose
/// name ends in `-export`, for the owner.
pub(in crate::sqlite) fn export(
    job: &Export<'_>,
    notify: impl FnOnce(&str) -> io::Result<()>,
) -> Result<Exported, Stopped> {
    export_with(job, notify, |_, dir| measure_space(dir))
}

/// `space` is the measurement seam: each filesystem is asked by its subject.
fn export_with(
    job: &Export<'_>,
    notify: impl FnOnce(&str) -> io::Result<()>,
    space: impl FnMut(ExportSubject, &ConfinedDir) -> io::Result<DiskSpace>,
) -> Result<Exported, Stopped> {
    // The id goes into the backup's name, so it is checked before anything.
    if !is_generation(job.generation) {
        return Err(Stopped {
            why: ExportRefusal::Generation,
            backup_removed: true,
            backup_name: None,
            detail: None,
        });
    }
    attempt(job, notify, space).map_err(|error| {
        let (why, backup_name) = classify(&error);
        Stopped {
            why,
            backup_removed: backup_name.is_none(),
            backup_name,
            detail: Some(Box::new(error)),
        }
    })
}

/// The refusal that an error carries, and whether the backup is gone.
fn classify(error: &SqliteError) -> (ExportRefusal, Option<String>) {
    let inner = match error {
        SqliteError::BackupRetryNaming { task, check } => {
            return (
                ExportRefusal::Naming {
                    task: task.clone(),
                    check,
                },
                None,
            );
        }
        SqliteError::BackupProject => return (ExportRefusal::Project, None),
        SqliteError::Io(error) => error.get_ref(),
        _ => None,
    };
    if let Some(left) = inner.and_then(|inner| inner.downcast_ref::<Uncleared>()) {
        return (classify(&left.operation).0, Some(left.name.clone()));
    }
    let why = if inner.is_some_and(|inner| inner.is::<UnsupportedLink>()) {
        ExportRefusal::Destination(DestinationFault::UnsupportedLink)
    } else if let Some(why) = inner.and_then(|inner| inner.downcast_ref::<ExportRefusal>()) {
        why.clone()
    } else if let Some(&over) = inner.and_then(|inner| inner.downcast_ref()) {
        ExportRefusal::TooLarge(over)
    } else {
        ExportRefusal::Failed
    };
    (why, None)
}

fn attempt(
    job: &Export<'_>,
    notify: impl FnOnce(&str) -> io::Result<()>,
    space: impl FnMut(ExportSubject, &ConfinedDir) -> io::Result<DiskSpace>,
) -> super::Result<Exported> {
    (job.proceed)("giving the notice")?;
    notify(NOTICE)?;
    (job.proceed)("measuring the filesystems")?;
    let destination = job.destination;
    let backups = job.data.root().open_dir("backups")?;
    // Every filesystem involved must hold both copies above its floor (R85).
    let rooms = [
        (ExportSubject::Destination, destination.parent()),
        (ExportSubject::DataDirectory, job.data.root()),
        (ExportSubject::Backups, &backups),
        (ExportSubject::Workspaces, job.workspaces),
    ];
    let mut unit = 4096;
    for (_, dir) in rooms {
        let stat = nix::sys::statvfs::fstatvfs(dir).map_err(io::Error::from)?;
        unit = unit.max(stat.fragment_size());
    }
    let space = RefCell::new(space);
    let require = |bytes| -> io::Result<()> {
        for (subject, dir) in rooms {
            let observed = (space.borrow_mut())(subject, dir)?;
            reserve(observed, subject, bytes)?;
        }
        Ok(())
    };
    copy_then(
        job.data,
        job.exclusion,
        &format!("{}-export", job.generation),
        Timestamp::now(),
        #[cfg(test)]
        |_| {},
        Watch {
            project: job.project,
            admit: &mut |snapshot| {
                let (database, blobs, blob_bytes) = survey(snapshot)?;
                // The database is one more file; no manifest exists yet.
                let files = usize::try_from(blobs).unwrap_or(usize::MAX);
                check_export(files.saturating_add(1), 0).map_err(writer_error)?;
                // An overflow needs more than any filesystem has.
                Ok(require(
                    peak(database, blobs, blob_bytes, unit).unwrap_or(u64::MAX),
                )?)
            },
            keeper: Some((job.keeper, job.state)),
            proceed: job.proceed,
            backups: Some(&backups),
            standalone_space: None,
        },
        |attempt, copy| {
            // The writer reads the manifest itself and needs only the count, so
            // the rows are not held while it works.
            let BackupCopy {
                directory, files, ..
            } = copy;
            let count = files.len();
            drop(files);
            (job.proceed)("writing the archive").map_err(|error| abandon(attempt, error.into()))?;
            // Part of that step: nothing is packed that fails its records.
            check_records(job, &backups, &directory, &attempt.root)
                .map_err(|error| abandon(attempt, error))?;
            let packed = pack(
                &attempt.root,
                count,
                destination.parent(),
                destination.name(),
                // Asked for the whole archive before it is staged, and for
                // nothing but the floors before it is linked.
                &mut |bytes| {
                    if bytes != 0 {
                        (job.proceed)("measuring room for the archive")?;
                        return Ok(require(charge(1, bytes, unit).unwrap_or(u64::MAX))?);
                    }
                    (job.proceed)("checking the floors")?;
                    Ok(require(0)?)
                },
                &mut |step| publication_step(job, step),
            )
            .map_err(|error| abandon(attempt, writer_error(error)))?;
            // The archive is published, or may be. A stop no longer ends the
            // attempt.
            let settlement = match packed.publication {
                Publication::Unconfirmed(publication) => Settlement::Unconfirmed {
                    directory,
                    publication,
                },
                Publication::Durable if !destination.durable() => {
                    Settlement::Unproven { directory }
                }
                Publication::Durable => {
                    (job.settling)("removing the temporary backup");
                    match attempt.discard() {
                        Ok(()) => Settlement::Complete,
                        Err(cleanup) => Settlement::BackupLeft { directory, cleanup },
                    }
                }
            };
            Ok(Exported {
                bytes: packed.bytes,
                manifest_digest: packed.manifest_digest,
                settlement,
            })
        },
    )
}

/// Every Task of the copy that is about to be packed, in every stored form.
fn check_records(
    job: &Export<'_>,
    backups: &ConfinedDir,
    directory: &str,
    copy: &ConfinedDir,
) -> super::Result<()> {
    // SQLite opens the database by name.
    backups.check_child_dir(directory, copy)?;
    let database = job
        .data
        .database_path()
        .with_file_name("backups")
        .join(directory)
        .join("orch.db");
    check_copy(&database, copy, CopyWalks::Tasks).map_err(|refused| {
        let (task, check) = match refused {
            CopyRefused::Record { task, check, .. } => (Some(task), check),
            CopyRefused::Finding(_) => (None, "a record check"),
            CopyRefused::Incomplete => (None, "a complete record check"),
        };
        io::Error::other(ExportRefusal::Record { task, check }).into()
    })
}

/// What the archive writer's steps mean to the stop.
fn publication_step(job: &Export<'_>, step: Step) -> Result<(), DataDirError> {
    let name = match step {
        Step::Stage => "staging the archive",
        Step::Member => "writing an archive member",
        Step::Sync => "syncing the archive",
        Step::ReadBack => "reading the archive back",
        Step::Link => {
            #[cfg(test)]
            super::probe(super::Phase::BeforeLink)?;
            (job.proceed)("linking the archive")?;
            #[cfg(test)]
            super::probe(super::Phase::LinkAdmitted)?;
            return Ok(());
        }
        Step::Linked => {
            (job.settling)("syncing the published archive");
            #[cfg(test)]
            super::probe(super::Phase::Linked)?;
            return Ok(());
        }
    };
    Ok((job.proceed)(name)?)
}

/// Refuse unless the filesystem keeps R85's floor free beyond the `bytes` still
/// to be written. The floor is owed on each, whatever the device numbers: two
/// numbers do not show two pools (btrfs subvolumes of one pool differ), so none
/// is compared.
fn reserve(space: DiskSpace, subject: ExportSubject, bytes: u64) -> io::Result<()> {
    if space.total == 0 {
        return Err(io::Error::other(ExportRefusal::Unmeasured { subject }));
    }
    match floor(space.total).checked_add(bytes) {
        Some(needed) if space.available >= needed => Ok(()),
        needed => Err(io::Error::other(ExportRefusal::Space {
            subject,
            needed: needed.unwrap_or(u64::MAX),
            free: space.available,
        })),
    }
}

/// The database's bytes, the number of distinct blobs and their bytes, in the
/// snapshot that is about to be copied.
fn survey(db: &Connection) -> super::Result<(u64, u64, u64)> {
    let pragma = |name| db.pragma_query_value(None, name, |row| row.get::<_, i64>(0));
    let database = pragma("page_count")?.checked_mul(pragma("page_size")?);
    let (blobs, bytes): (i64, i64) = db.query_row(
        "SELECT count(*), coalesce(sum(size),0)
         FROM (SELECT max(size) size FROM blobs GROUP BY sha256)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let number = |value: Option<i64>| {
        value
            .and_then(|value| u64::try_from(value).ok())
            .ok_or_else(|| refused("the database states a size that no file can have"))
    };
    Ok((
        number(database)?,
        number(Some(blobs))?,
        number(Some(bytes))?,
    ))
}

/// What `files` files of `bytes` bytes can occupy: a 64th more for the
/// filesystem's own records, and two units of `unit` bytes for each file.
fn charge(files: u64, bytes: u64, unit: u64) -> Option<u64> {
    let rounding = files.checked_mul(unit.checked_mul(2)?)?;
    bytes.checked_add(bytes.div_ceil(64))?.checked_add(rounding)
}

/// D13: what the backup and its archive can occupy together, or `None` where
/// the arithmetic overflows. `database` and `blob_bytes` are file contents.
fn peak(database: u64, blobs: u64, blob_bytes: u64, unit: u64) -> Option<u64> {
    // `blobs`, its `sha256` and `repos`, and at most one shard of each level
    // for each blob.
    let directories = 3 + blobs.min(256) + blobs.min(65_536);
    let manifest = blobs.checked_add(1)?.checked_mul(192)?.checked_add(512)?;
    let contents = database.checked_add(blob_bytes)?.checked_add(manifest)?;
    // The database, the manifest and the backup's own directory are three more.
    let files = blobs.checked_add(directories + 3)?;
    let backup = charge(files, contents, unit)?.checked_add(16 << 20)?;
    // A tar member is a 512-byte header and its contents, padded to 512.
    let member = |bytes: u64| bytes.checked_next_multiple_of(512)?.checked_add(512);
    let archive = [
        member(manifest)?,
        blobs.checked_add(directories)?.checked_mul(512)?,
        blob_bytes,
        blobs.checked_mul(511)?,
        member(database)?,
        // The database's size record, from 8 GiB on.
        if database >= 8 << 30 { 1024 } else { 0 },
    ]
    .into_iter()
    .try_fold(1024, u64::checked_add)?;
    backup.checked_add(charge(1, archive, unit)?)
}

/// The writer's I/O errors stay typed. Its other refusals keep their words.
fn writer_error(error: DataDirError) -> SqliteError {
    let fault = |fault| io::Error::other(ExportRefusal::Destination(fault)).into();
    match error {
        // Only the exclusive link answers so: the name appeared meanwhile.
        DataDirError::Io(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            fault(DestinationFault::NameTaken)
        }
        DataDirError::Io(error) => error.into(),
        DataDirError::Confined(error) => error.into(),
        other => refused(other.to_string()),
    }
}

// Two attributes, so that Clippy sees a test module.
#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
