//! Inactive R75 backup. `SqliteStorage::backup` supplies the locked data
//! directory and keeps its stop permit and WAL keeper until this call settles.
//! The future owner boundary supplies the bound project and generation.
use super::{BackupCopy, Uncleared, Watch, copy_then, is_generation, measure_space, refused};
use crate::{
    data_dir::{
        DataDir,
        backup::admission::{self, Failed, LeftBehind, Refusal},
        confined::{ConfinedDir, ConfinedError, identity_changed},
    },
    sqlite::{
        ConnectionHandle, DeletionExclusion, FailureState, Result, SqliteError,
        migrations::DiskSpace,
    },
};
use jiff::Timestamp;
use rusqlite::Connection;
use std::io;

pub(in crate::sqlite) struct Standalone<'a> {
    pub data: &'a DataDir,
    pub project: &'a str,
    pub generation: &'a str,
    pub exclusion: &'a DeletionExclusion,
    pub keeper: &'a ConnectionHandle<'a>,
    pub state: &'a FailureState,
    pub proceed: &'a dyn Fn(&'static str) -> io::Result<()>,
}

pub(in crate::sqlite) type Produced = std::result::Result<BackupCopy, Box<Failed<SqliteError>>>;

/// Why the owner got no standalone backup. Nothing here carries a file's path;
/// the error behind it goes to the daemon's log.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BackupRefusal {
    #[error("backup refused: only the owner may back up")]
    NotOwner,
    #[error("backup refused: another backup or export is in progress")]
    Busy,
    #[error("backup refused: the daemon is stopping")]
    Sealed,
    #[error("backup stopped before settlement")]
    Stopped,
    #[error("backup refused: storage is unavailable")]
    Unavailable,
    #[error("backup refused: the generation is not a stored id")]
    Generation,
    #[error("backup refused: the source does not belong to a single bound project")]
    Project,
    #[error("backup refused: retry completeness failed ({check}) for {}", .task.as_deref().unwrap_or("task unidentifiable"))]
    Naming {
        task: Option<String>,
        check: &'static str,
    },
    /// R85: the one measured shortage.
    #[error(
        "quota_exceeded: the backup needs {needed} bytes free on the data directory's \
         filesystem, which has {free}"
    )]
    Space { needed: u64, free: u64 },
    #[error("backup space measurement unavailable")]
    Measurement,
    #[error("backup size calculation failed")]
    Calculation,
    /// `backups/` is not proven to share the data directory's mount. The text
    /// says why and gives the remedy.
    #[error("{0}")]
    Parent(String),
    #[error("backup refused: the backup failed")]
    Failed,
}

/// A refused backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupRefused {
    pub why: BackupRefusal,
    /// The directory below `backups/` whose removal is unconfirmed. Without
    /// one, nothing of the attempt remains.
    pub left: Option<String>,
}

/// What the error of an attempt means to the owner.
pub(in crate::sqlite) fn refusal(cause: &SqliteError) -> BackupRefusal {
    let inner = match cause {
        SqliteError::BackupRetryNaming { task, check } => {
            return BackupRefusal::Naming {
                task: task.clone(),
                check,
            };
        }
        SqliteError::BackupProject => return BackupRefusal::Project,
        SqliteError::StorageUnavailable(_) => return BackupRefusal::Unavailable,
        SqliteError::Io(error) => error.get_ref(),
        _ => None,
    };
    let Some(inner) = inner else {
        return BackupRefusal::Failed;
    };
    if let Some(why) = inner.downcast_ref::<BackupRefusal>() {
        return why.clone();
    }
    if let Some(parent) = inner.downcast_ref::<ParentRefused>() {
        return BackupRefusal::Parent(parent.to_string());
    }
    match inner.downcast_ref::<Refusal>() {
        Some(&Refusal::Space { needed, free }) => BackupRefusal::Space { needed, free },
        Some(Refusal::Measurement(_)) => BackupRefusal::Measurement,
        Some(Refusal::Calculation) => BackupRefusal::Calculation,
        None => BackupRefusal::Failed,
    }
}

pub(in crate::sqlite) fn run(job: &Standalone<'_>) -> Produced {
    run_with(job, || measure_space(job.data.root()))
}

pub(in crate::sqlite) fn run_with(
    job: &Standalone<'_>,
    mut measure: impl FnMut() -> io::Result<DiskSpace>,
) -> Produced {
    let result = (|| {
        if let Some(failure) = job.state.failure() {
            return Err(SqliteError::StorageUnavailable(failure));
        }
        if !is_generation(job.generation) {
            return Err(refused("backup refused: the generation is not a stored id"));
        }
        (job.proceed)("checking the backup directory")?;
        let backups = open_parent(job.data)?;
        copy_then(
            job.data,
            job.exclusion,
            job.generation,
            Timestamp::now(),
            #[cfg(test)]
            |_| {},
            Watch {
                project: job.project,
                admit: &mut |_| Ok(()),
                keeper: Some((job.keeper, job.state)),
                proceed: job.proceed,
                backups: Some(&backups),
                standalone_space: Some(&mut measure),
            },
            |_, copy| Ok(copy),
        )
    })();
    result.map_err(|error| {
        let (operation, cleanup) = match error {
            SqliteError::Io(error) => match error.downcast::<Uncleared>() {
                Ok(left) => (
                    *left.operation,
                    Some(LeftBehind {
                        directory: left.name,
                        error: left.cleanup,
                    }),
                ),
                Err(error) => (SqliteError::Io(error), None),
            },
            operation => (operation, None),
        };
        let cause = if let Some(failure) = job.state.failure() {
            tracing::warn!(%operation, "standalone backup refused");
            SqliteError::StorageUnavailable(failure)
        } else {
            operation
        };
        Box::new(Failed { cause, cleanup })
    })
}

#[derive(Debug, thiserror::Error)]
#[error(
    "cannot use backups/ on the data directory's mount: {0}; leave restore files intact, return \
     backups/ to the data directory's mount while stopped and idle, then use export to copy to \
     another disk"
)]
struct ParentRefused(String);

fn parent_error(error: impl std::fmt::Display) -> SqliteError {
    io::Error::other(ParentRefused(error.to_string())).into()
}

fn open_parent(data: &DataDir) -> Result<ConfinedDir> {
    data.root().open_dir_no_mount("backups").map_err(|error| {
        if matches!(&error, ConfinedError::Io(e) if e.raw_os_error() == Some(nix::errno::Errno::EXDEV as i32)) {
            parent_error(format_args!("mount crossing detected ({error})"))
        } else {
            parent_error(format_args!("mount identity could not be verified ({error})"))
        }
    })
}

pub(super) fn check_parent(data: &DataDir, held: &ConfinedDir) -> Result<()> {
    if open_parent(data)?.identity()? != held.identity()? {
        return Err(parent_error(identity_changed("backups".as_ref())));
    }
    Ok(())
}

pub(super) fn admit(space: io::Result<DiskSpace>, bytes: u64) -> Result<()> {
    admission::require(space, bytes).map_err(size_error)
}

fn size_error(error: Refusal) -> SqliteError {
    io::Error::other(error).into()
}

pub(super) fn size(snapshot: &Connection) -> Result<u64> {
    let pages = snapshot.pragma_query_value(None, "page_count", |row| row.get(0))?;
    let page_size = snapshot.pragma_query_value(None, "page_size", |row| row.get(0))?;
    let mut bytes = admission::backup_bytes(pages, page_size, []).map_err(size_error)?;
    let mut statement =
        snapshot.prepare("SELECT min(size), max(size) FROM blobs GROUP BY sha256")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let size: i64 = row.get(0)?;
        if row.get::<_, i64>(1)? != size {
            return Err(size_error(Refusal::Calculation));
        }
        bytes = admission::add_blob_bytes(bytes, size).map_err(size_error)?;
    }
    Ok(bytes)
}
