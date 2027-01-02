//! An archive import's marker publication (R115 at the R138 boundary), which
//! nothing calls. It is the one writer of a format 2 marker on the disk.
//!
//! [`publish_forward`] is the swap's step 3 for an import: it publishes and moves
//! no member, because the first run moves them on `--continue`'s own path. The
//! caller holds the data directory from staging to the end of that path.
use super::{
    super::{
        Preconditions, Result, Staged,
        confirm::{check_archive_destination, open_alone},
        hash_database,
        marker::{MEMBERS, archive::ArchiveMarker},
        recover,
        recover::archive::record,
    },
    Gate, Record, prepare_marker, publish_whole, refused,
};
use crate::data_dir::{DataDir, backup::restore::Kind};
use std::ffi::OsStr;

/// Publish the first marker of an archive import over what `staged` left.
/// `confirmed` is the recovery record that the owner's consent wrote: it gives
/// the marker's two bindings, and the destination that the staged database must
/// already record. A refusal comes before any write.
pub(in crate::sqlite::restore) fn publish_forward(
    data: &DataDir,
    pre: &Preconditions<'_>,
    restore: &Record<'_>,
    staged: &Staged,
    confirmed: &record::Record,
    gate: Gate<'_>,
) -> Result<ArchiveMarker> {
    let marker = prepare_marker(data, pre, restore, staged)?;
    if pre.kind != Kind::Full {
        return Err(refused("an archive holds a full backup"));
    }
    // R113: the destination has no database. A log or a journal left beside the
    // installed one would be read as its own.
    for name in MEMBERS[..3]
        .iter()
        .map(|member| member.name)
        .chain(["orch.db-journal"])
    {
        if data.root().has_entry(OsStr::new(name))? {
            return Err(refused(format!("the destination holds {name}")));
        }
    }
    // The bytes that will be installed, and the directory that they record: the
    // source's until the stamp binds the confirmed one.
    let directory = marker.staging_directory();
    let staging = &staged.directories.staging;
    if hash_database(staging)? != staged.database_sha256 {
        return Err(refused("the staged database changed after it was staged"));
    }
    let database = data
        .database_path()
        .with_file_name(&directory)
        .join("orch.db");
    let connection = open_alone(&database)?;
    check_archive_destination(&connection, Some(&confirmed.project_dir.path))?;
    connection.close().map_err(|(_, error)| error)?;

    staged.check_directories(data.root())?;
    let marker = ArchiveMarker::new(marker, &confirmed.project_id, &confirmed.archive_sha256)?;
    publish(data, &marker, None, gate)?;
    Ok(marker)
}

/// R138's whole-file sequence for a format 2 marker, with the data directory
/// still held under its names. A later version replaces only the `expected`
/// bytes. Return the bytes that were published and synced.
pub(in crate::sqlite::restore) fn publish(
    data: &DataDir,
    marker: &ArchiveMarker,
    expected: Option<&[u8]>,
    gate: Gate<'_>,
) -> Result<Vec<u8>> {
    let root = data.root();
    let bytes = marker.encode()?;
    // What is published is what a reader accepts, the size included.
    ArchiveMarker::decode(&bytes)?;
    let held = || data.check_lock_names().map_err(refused);
    held()?;
    publish_whole(root, &bytes, gate, || {
        held()?;
        match expected {
            Some(expected) => recover::verify_marker(root, expected),
            None => Ok(()),
        }
    })?;
    Ok(bytes)
}
