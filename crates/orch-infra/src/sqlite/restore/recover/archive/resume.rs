//! R115's restart of `--continue` for an archive import, up to its first
//! restore action. Nothing calls it. It takes the data directory lock and
//! publishes the holder, or is handed the lock that the import's first run has
//! held since before its marker. Then it verifies, removes the temporary marker
//! files and rewrites the recovery record. It moves no member, publishes no
//! marker and no discovery entry, and opens no database.
use super::{
    super::{remove_temporaries, temporaries},
    Command, LayoutRead,
    binding::{self, Selection, Verified},
    record::{BootId, Record},
    writer::{self, Staged},
};
use crate::{
    data_dir::{DataDir, DataDirError, Holder, stopped::StoppedGuard},
    sqlite::{
        Result, SqliteError,
        restore::{
            marker,
            recover::{self, refused},
        },
    },
};
use std::{ffi::OsStr, io, path::Path};

#[derive(Debug, thiserror::Error)]
pub(in crate::sqlite::restore) enum ResumeError {
    #[error(transparent)]
    Custody(#[from] DataDirError),
    #[error(transparent)]
    Recovery(#[from] SqliteError),
}

/// What `--continue` may act on next, with the data directory still locked.
/// Each later action owes its own checks and syncs.
#[derive(Debug)]
pub(in crate::sqlite::restore) struct Resumed {
    pub(in crate::sqlite::restore) data: DataDir,
    /// The marker, and where the members lie: `MoveForward` has members to
    /// move; `FinalCheck` has passed it, and discovery is what remains.
    pub(in crate::sqlite::restore) layout: LayoutRead,
    /// The record as this restart rewrote it.
    pub(in crate::sqlite::restore) record: Record,
}

/// Each step that changes or syncs something passes this before it happens.
#[derive(Debug)]
pub(super) enum Step<'a> {
    Cleanup(recover::Step<'a>),
    Record(writer::Step<'a>),
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

// Runs where a restart first looks for the marker, so that a test can read what
// stands on disk at that moment.
#[cfg(test)]
thread_local! {
    static AT_MARKER_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
}

/// [`resume`] from its first read of the restore on, for the first run of an
/// import: it published its marker under `data`, which is not let go in between,
/// and both run the same checks from here.
pub(in crate::sqlite::restore) fn resume_held(
    data: DataDir,
    data_home: &Path,
    project_dir: &Path,
) -> std::result::Result<Option<Resumed>, ResumeError> {
    held_at(data, data_home, project_dir, BootId::current, &mut |_| {
        Ok(())
    })
}

/// None means nothing has the standing marker's name, and then nothing but the
/// holder record was written: the scratch directory is the importer's. The
/// destination comes from the owner's own selection, not from the record. An
/// error authorizes nothing, even where the new record already stands.
pub(in crate::sqlite::restore) fn resume(
    data_dir: &Path,
    holder: &Holder,
    data_home: &Path,
    project_dir: &Path,
) -> std::result::Result<Option<Resumed>, ResumeError> {
    resume_at(
        data_dir,
        holder,
        data_home,
        project_dir,
        BootId::current,
        &mut |_| Ok(()),
    )
}

pub(super) fn resume_at(
    data_dir: &Path,
    holder: &Holder,
    data_home: &Path,
    project_dir: &Path,
    boot: impl FnOnce() -> Result<BootId>,
    gate: Gate<'_>,
) -> std::result::Result<Option<Resumed>, ResumeError> {
    // The holder stands before anything of the restore is read.
    let data = StoppedGuard::acquire(data_dir)?.recover(holder)?;
    held_at(data, data_home, project_dir, boot, gate)
}

fn held_at(
    data: DataDir,
    data_home: &Path,
    project_dir: &Path,
    boot: impl FnOnce() -> Result<BootId>,
    gate: Gate<'_>,
) -> std::result::Result<Option<Resumed>, ResumeError> {
    data.check_lock_names()?;
    let root = data.root();
    #[cfg(test)]
    if let Some(look) = AT_MARKER_READ.take() {
        look();
    }
    if !root
        .has_entry(OsStr::new(marker::NAME))
        .map_err(SqliteError::from)?
    {
        return Ok(None);
    }
    let boot_id = boot()?;
    let selection = Selection {
        data: &data,
        data_home,
        project_dir,
    };
    // Every check of recovery, the final check included where only it is left.
    let verify = || -> Result<Verified> {
        binding::verify_with_boot(&selection, Command::Continue, || Ok(boot_id.clone()))?
            .ok_or_else(|| refused("the standing marker disappeared"))
    };
    let admitted = verify()?;
    let temporaries = temporaries(root)?;
    data.check_lock_names()?;
    remove_temporaries(root, temporaries, &mut |step| gate(Step::Cleanup(step)))?;

    let current = verify()?;
    if !unchanged(&admitted, &current)? {
        return Err(refused("recovery observations changed after admission").into());
    }
    let (layout, record) = writer::rewrite(
        &selection,
        current,
        boot_id.clone(),
        &Staged::default(),
        &mut |step| gate(Step::Record(step)),
    )?;
    Ok(Some(Resumed {
        data,
        layout,
        record,
    }))
}

/// Whether the second verification saw exactly what the first one admitted.
fn unchanged(admitted: &Verified, current: &Verified) -> Result<bool> {
    Ok(admitted.layout.marker == current.layout.marker
        && admitted.layout.route == current.layout.route
        && admitted.record == current.record
        && admitted.observed == current.observed
        && binding::identity(&admitted.scratch)? == binding::identity(&current.scratch)?)
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
