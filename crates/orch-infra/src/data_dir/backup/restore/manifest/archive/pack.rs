//! Inactive R80 writer. The caller holds a finished backup and an admitted
//! destination parent. Publication settles only this attempt's inode.
use super::{
    BLOCK, COPY, ConfinedDir, ConfinedError, DATABASE, DataDirError, FileAccess, MANIFEST,
    OCTAL_END, admission, check_staged, owed, read_staged,
};
use crate::{
    blob::BlobHash,
    data_dir::backup::restore::{Entry, open_blob, read_and_compare},
};
use nix::sys::stat::Mode;
#[cfg(test)]
use std::fs::File;
use std::{
    ffi::OsStr,
    io::{self, BufWriter, Read, Write},
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
};
use tar::{Builder, EntryType, Header};

/// The final link was unsupported and the staged inode still has zero links.
#[derive(Debug, thiserror::Error)]
#[error("archive publication link is unsupported: {0}")]
pub(crate) struct UnsupportedLink(#[source] io::Error);

#[cfg(test)]
thread_local! {
    pub(crate) static LINK_FAULT: std::cell::Cell<Option<io::ErrorKind>> = const { std::cell::Cell::new(None) };
    /// Fails the linked file's sync with this errno, in place of the sync.
    pub(crate) static LINKED_SYNC_FAULT: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

#[derive(Debug)]
#[must_use]
pub(crate) struct Packed {
    pub bytes: u64,
    pub manifest_digest: BlobHash,
    pub publication: Publication,
}

#[derive(Debug)]
#[must_use]
pub(crate) enum Publication {
    /// The linked file and then the directory entry in the opened parent were
    /// synced.
    Durable,
    /// The entry was linked or may have been linked. Keep the backup.
    Unconfirmed(ConfinedError),
}

/// Where a publication is, given to the caller as it gets there. An error from
/// any step before [`Step::Linked`] ends the attempt with nothing at the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// The unnamed archive is about to be staged.
    Stage,
    /// The next member is about to be written.
    Member,
    /// The staged archive is about to be synced.
    Sync,
    /// The synced archive is about to be read back.
    ReadBack,
    /// The exclusive link is the next call: `Ok` admits it.
    Link,
    /// The archive is linked and its syncs are next. The answer is not used,
    /// for no error takes the name back.
    Linked,
}

/// An error means this attempt put nothing at `name`.
pub(crate) fn pack(
    backup: &ConfinedDir,
    files: usize,
    parent: &ConfinedDir,
    name: &OsStr,
    space: &mut dyn FnMut(u64) -> Result<(), DataDirError>,
    step: &mut dyn FnMut(Step) -> Result<(), DataDirError>,
) -> Result<Packed, DataDirError> {
    pack_inner(
        backup,
        files,
        parent,
        name,
        space,
        step,
        #[cfg(test)]
        &mut |_, _| Ok(()),
    )
}

fn pack_inner(
    backup: &ConfinedDir,
    files: usize,
    parent: &ConfinedDir,
    name: &OsStr,
    space: &mut dyn FnMut(u64) -> Result<(), DataDirError>,
    step: &mut dyn FnMut(Step) -> Result<(), DataDirError>,
    #[cfg(test)] probe: &mut dyn FnMut(Phase, &File) -> io::Result<()>,
) -> Result<Packed, DataDirError> {
    let component = name.as_bytes();
    if matches!(component, b"" | b"." | b"..")
        || component.contains(&b'/')
        || component.contains(&0)
    {
        return Err(ConfinedError::InvalidName(name.to_owned()).into());
    }
    let source = backup.open_file(MANIFEST, FileAccess::Untrusted)?;
    let length = source.metadata()?.len();
    admission::check_export(files, length)?;
    let mut bytes = Vec::with_capacity(length as usize + 1);
    source.take(length + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != length {
        return Err(io::Error::other("the backup manifest changed length").into());
    }
    let (manifest, _, manifest_digest) = admission::parse_layout(&bytes)?;
    if manifest.files.len() != files {
        return Err(io::Error::other("the backup manifest has a different file count").into());
    }
    let members = owed(&manifest)?;
    let archive_bytes = archive_length(
        std::iter::once(length).chain(members.values().map(|row| row.map_or(0, |r| r.size))),
    )?;
    space(archive_bytes)?;

    step(Step::Stage)?;
    let staged = parent.stage_publication(&[], Mode::from_bits_truncate(0o600))?;
    check_staged(&staged)?;
    let mut builder = Builder::new(BufWriter::with_capacity(COPY, &staged));
    append_member(&mut builder, MANIFEST, false, length, |out| {
        out.write_all(&bytes)?;
        Ok(())
    })?;
    drop(bytes);
    for (name, row) in members {
        step(Step::Member)?;
        append_member(
            &mut builder,
            name,
            row.is_none(),
            row.map_or(0, |row| row.size),
            |out| {
                if let Some(row) = row {
                    let entry = Entry {
                        name: &row.name,
                        size: row.size,
                        sha256: &row.sha256,
                    };
                    let source = if name == DATABASE {
                        backup.open_file(DATABASE, FileAccess::Untrusted)?
                    } else {
                        open_blob(backup, &entry)?
                    };
                    read_and_compare(source, &entry, out)?;
                }
                Ok(())
            },
        )?;
        #[cfg(test)]
        if row.is_some() {
            probe(Phase::WritePayloads, &staged)?;
        }
    }
    drop(manifest);
    builder
        .into_inner()?
        .into_inner()
        .map_err(|error| error.into_error())?;
    if staged.metadata()?.len() != archive_bytes {
        return Err(io::Error::other("the staged archive has an unexpected length").into());
    }
    step(Step::Sync)?;
    #[cfg(test)]
    probe(Phase::FileSync, &staged)?;
    staged.sync_all()?;
    step(Step::ReadBack)?;
    #[cfg(test)]
    probe(Phase::Readback, &staged)?;
    read_staged(&staged, manifest_digest)?;
    space(0)?;
    #[cfg(test)]
    probe(Phase::BeforeLink, &staged)?;

    // Nothing may come between this admission and the link.
    step(Step::Link)?;
    #[cfg(not(test))]
    let linked = parent.link_publication(&staged, name);
    #[cfg(test)]
    let linked = match LINK_FAULT.take() {
        Some(kind) => Err(io::Error::from(kind).into()),
        None => parent.link_publication(&staged, name),
    };
    #[cfg(test)]
    let linked =
        linked.and_then(|()| probe(Phase::AfterLink, &staged).map_err(ConfinedError::from));
    let publication = match linked {
        Ok(()) => {
            let _ = step(Step::Linked);
            // The link changed the file's link count, which a directory sync
            // need not write (ext without a journal does not) and `sync_data`
            // may skip: `sync_all` the file again, before the directory.
            #[cfg(not(test))]
            let synced = staged.sync_all();
            #[cfg(test)]
            let synced = match LINKED_SYNC_FAULT.take() {
                Some(errno) => Err(io::Error::from_raw_os_error(errno)),
                None => staged.sync_all(),
            };
            match synced
                .map_err(ConfinedError::from)
                .and_then(|()| parent.sync_publication(&[]))
            {
                Ok(()) => Publication::Durable,
                Err(error) => Publication::Unconfirmed(error),
            }
        }
        Err(error)
            if staged
                .metadata()
                .is_ok_and(|metadata| metadata.nlink() == 0) =>
        {
            if matches!(&error, ConfinedError::Io(error) if error.kind() == io::ErrorKind::AlreadyExists)
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "export refused: the destination name exists; nothing was replaced",
                )
                .into());
            }
            return Err(match error {
                ConfinedError::Io(error) if error.kind() == io::ErrorKind::Unsupported => {
                    io::Error::new(io::ErrorKind::Unsupported, UnsupportedLink(error)).into()
                }
                error => error.into(),
            });
        }
        Err(error) => Publication::Unconfirmed(error),
    };
    Ok(Packed {
        bytes: archive_bytes,
        manifest_digest,
        publication,
    })
}

fn archive_length(sizes: impl IntoIterator<Item = u64>) -> Result<u64, DataDirError> {
    sizes
        .into_iter()
        .try_fold(2 * BLOCK, |total, size| {
            let extension = if size >= OCTAL_END { 2 * BLOCK } else { 0 };
            total
                .checked_add(BLOCK + extension)?
                .checked_add(size.checked_next_multiple_of(BLOCK)?)
        })
        .ok_or_else(|| io::Error::other("packed archive length overflow").into())
}

fn append_member<W: Write>(
    builder: &mut Builder<W>,
    name: &str,
    directory: bool,
    size: u64,
    payload: impl FnOnce(&mut W) -> Result<(), DataDirError>,
) -> Result<(), DataDirError> {
    let mut header = Header::new_ustar();
    let raw = header
        .as_ustar_mut()
        .expect("Header::new_ustar creates a ustar header");
    let name_field = raw
        .name
        .get_mut(..name.len())
        .ok_or_else(|| io::Error::other("the packed archive member name is too long"))?;
    name_field.copy_from_slice(name.as_bytes());
    header.set_entry_type(if directory {
        EntryType::Directory
    } else {
        EntryType::Regular
    });
    header.set_mode(if directory { 0o700 } else { 0o600 });
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    if size >= OCTAL_END {
        builder.append_pax_extensions([("size", size.to_string().as_bytes())])?;
        header.set_size(0);
    } else {
        header.set_size(size);
    }
    header.set_cksum();
    // Builder frames headers and records only (ADR 0037). It pads according to
    // the bytes copied, so the empty reader writes neither payload nor padding.
    builder.append(&header, io::empty())?;
    payload(builder.get_mut())?;
    let padding = ((BLOCK - size % BLOCK) % BLOCK) as usize;
    builder
        .get_mut()
        .write_all(&[0; BLOCK as usize][..padding])?;
    Ok(())
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    WritePayloads,
    FileSync,
    Readback,
    BeforeLink,
    AfterLink,
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
