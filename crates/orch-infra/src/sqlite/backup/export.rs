//! Switched-off R80 caller: a temporary R75 backup, packed into a directory the
//! owner chose. Nothing calls it. `orch db export`, the owner's authority and
//! the path to that directory come later (T23).
use super::{BackupCopy, abandon, copy_then, refused};
use crate::{
    blob::BlobHash,
    data_dir::{
        DataDir, DataDirError,
        backup::restore::manifest::archive::pack::{Publication, pack},
        confined::{ConfinedDir, ConfinedError},
    },
    sqlite::{DeletionExclusion, Result, SqliteError, migrations::DiskSpace},
};
use jiff::Timestamp;
use std::{ffi::OsStr, io};

/// R80's one-line notice.
pub(super) const NOTICE: &str = "note: the export holds private project data, including historical \
machine details (paths, process ids, boot ids); anyone who can read the file can read them";

/// A complete archive stands at the name, or may: `settlement` says which.
#[derive(Debug)]
#[must_use]
pub(super) struct Exported {
    pub bytes: u64,
    pub manifest_digest: BlobHash,
    pub settlement: Settlement,
}

#[derive(Debug)]
pub(super) enum Settlement {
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
}

/// Give `notify` the notice, then write the project's archive at `name` in the
/// owner's opened `parent`. `data`, `exclusion` and `generation`, and the
/// stability of the backup hierarchy, are as for [`super::copy`]. The caller
/// owns the owner's authority, the path to `parent` and keeping it outside the
/// data directory. An error means this call put nothing at `name`, and says so
/// if a temporary backup could not be removed. Process exit can leave that
/// backup for the owner.
pub(super) fn export(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    generation: u64,
    parent: &ConfinedDir,
    name: &OsStr,
    notify: impl FnOnce(&str) -> io::Result<()>,
) -> Result<Exported> {
    export_with(
        data,
        exclusion,
        generation,
        parent,
        name,
        notify,
        destination_space,
    )
}

fn export_with(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    generation: u64,
    parent: &ConfinedDir,
    name: &OsStr,
    notify: impl FnOnce(&str) -> io::Result<()>,
    mut space: impl FnMut(&ConfinedDir) -> io::Result<DiskSpace>,
) -> Result<Exported> {
    notify(NOTICE)?;
    copy_then(
        data,
        exclusion,
        generation,
        Timestamp::now(),
        #[cfg(test)]
        |_| {},
        |attempt, copy| {
            // The writer reads the manifest itself and needs only the count, so
            // the rows are not held while it works.
            let BackupCopy {
                directory, files, ..
            } = copy;
            let count = files.len();
            drop(files);
            let packed = pack(&attempt.root, count, parent, name, &mut |bytes| {
                reserve(space(parent)?, bytes)
            })
            .map_err(|error| abandon(attempt, writer_error(error)))?;
            let settlement = match packed.publication {
                Publication::Unconfirmed(publication) => Settlement::Unconfirmed {
                    directory,
                    publication,
                },
                Publication::Durable => match attempt.discard() {
                    Ok(()) => Settlement::Complete,
                    Err(cleanup) => Settlement::BackupLeft { directory, cleanup },
                },
            };
            Ok(Exported {
                bytes: packed.bytes,
                manifest_digest: packed.manifest_digest,
                settlement,
            })
        },
    )
}

/// Refuse unless the destination's filesystem keeps R85's floor free beyond the
/// `bytes` the archive still needs. The floor is owed there whatever the device
/// number: two numbers do not show two pools (btrfs subvolumes of one pool
/// differ), so none is compared.
fn reserve(space: DiskSpace, bytes: u64) -> std::result::Result<(), DataDirError> {
    let refuse = |reason: String| -> std::result::Result<(), DataDirError> {
        Err(io::Error::other(format!("export refused: {reason}")).into())
    };
    if space.total == 0 {
        return refuse(
            "the destination reports no filesystem capacity, so its free space cannot be checked"
                .into(),
        );
    }
    let floor = (5u64 << 30).max(space.total.div_ceil(20));
    match floor.checked_add(bytes) {
        Some(required) if space.available >= required => Ok(()),
        _ => refuse(format!(
            "the destination needs {bytes} bytes and {floor} bytes kept free, and has {} available",
            space.available
        )),
    }
}

fn destination_space(dir: &ConfinedDir) -> io::Result<DiskSpace> {
    let stat = nix::sys::statvfs::fstatvfs(dir)?;
    let block = stat.fragment_size();
    Ok(DiskSpace {
        available: capacity(stat.blocks_available(), block)?,
        total: capacity(stat.blocks(), block)?,
    })
}

// fsblkcnt_t is 32 bits on macOS and 64 bits on Linux.
fn capacity(blocks: impl Into<u64>, block: u64) -> io::Result<u64> {
    blocks
        .into()
        .checked_mul(block)
        .ok_or_else(|| io::Error::other("the destination's filesystem size overflows"))
}

/// The writer's I/O errors stay typed. Its other refusals keep their words.
fn writer_error(error: DataDirError) -> SqliteError {
    match error {
        DataDirError::Io(error) => error.into(),
        DataDirError::Confined(error) => error.into(),
        other => refused(other.to_string()),
    }
}

// Two attributes, so that Clippy sees a test module.
#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
