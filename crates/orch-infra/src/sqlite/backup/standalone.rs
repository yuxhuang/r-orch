//! Inactive R75 backup. The future owner boundary supplies the locked data
//! directory, bound project and generation, and keeps its stop permit and WAL
//! keeper until this call settles.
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

pub(in crate::sqlite) fn run(
    job: &Standalone<'_>,
) -> std::result::Result<BackupCopy, Box<Failed<SqliteError>>> {
    run_with(job, || measure_space(job.data.root()))
}

pub(super) fn run_with(
    job: &Standalone<'_>,
    mut measure: impl FnMut() -> io::Result<DiskSpace>,
) -> std::result::Result<BackupCopy, Box<Failed<SqliteError>>> {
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

fn parent_error(error: impl std::fmt::Display) -> SqliteError {
    refused(format!(
        "cannot use backups/ on the data directory's mount: {error}; leave restore files \
                     intact, return backups/ to the data directory's mount while stopped and idle, \
                     then use export to copy to another disk"
    ))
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
