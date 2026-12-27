//! R113 and R114: a packed backup written into new private scratch through the
//! confined-directory module, and then held to the full backup reader. Nothing
//! calls it. It installs nothing, writes no marker or discovery file, and does
//! not open the database: restore staging checks that and the blob
//! registrations, and the free space again (R138 step 1).
//!
//! The reading is the reader's own, on one descriptor. No path comes from a
//! header: each is computed from a row of the admitted manifest or from the
//! layout. The attempt records what it makes and removes only that. A stopped
//! process can leave scratch for the stopped importer to reclaim (R115).
use super::{
    super::{
        super::super::super::{
            DataDirError,
            confined::{ConfinedDir, ConfinedError, EntryIdentity, identity_changed},
        },
        DATABASE, Limits, MANIFEST, Row, admission, read_expecting, refused,
    },
    Admitted, COPY, FullManifest, WalkPoint, admit, check_unchanged, owed, read_at, walk,
};
use crate::{blob::BlobHash, sqlite::migrations::DiskSpace};
use nix::sys::stat::Mode;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::File,
    io::{self, Write},
    ops::Range,
    sync::atomic::{AtomicBool, Ordering},
};

/// A scratch directory that held the archive's members when it was verified,
/// and what the admitted manifest said of them.
#[derive(Debug)]
pub(crate) struct Unpacked<'a> {
    pub manifest: FullManifest,
    /// Of the manifest's bytes, for the source binding of R115.
    pub manifest_digest: BlobHash,
    /// Of the entire held archive, including its framing and padding.
    pub archive_digest: BlobHash,
    pub payload_bytes: u64,
    /// Kept until the caller discards it. Dropping it removes nothing.
    pub scratch: Scratch<'a>,
}

/// The points at which a test changes or fails the attempt.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Point {
    /// The scratch directory exists and is empty.
    Created,
    /// A payload file is about to be created.
    Member,
    /// Every member is written and synced.
    Written,
    PayloadWindow(u64),
    VerifyWindow(u64),
    DigestWindow(u64),
    /// The tree matched. The source has not had its last check.
    Verified,
}

#[cfg(test)]
type Probe<'a> = &'a mut dyn FnMut(Point) -> io::Result<()>;

/// Unpack the archive `archive` of `source` into the new directory `scratch` of
/// `parent`, admitting it first as [`admission::admit`] says. A failure removes
/// what the attempt made, and says so if it could not.
///
/// The caller holds the destination lock, and keeps the names below `parent`
/// stable from this call until it has discarded or used the result.
pub(crate) fn unpack<'a>(
    source: &ConfinedDir,
    archive: &OsStr,
    parent: &'a ConfinedDir,
    scratch: &str,
    available_bytes: u64,
    filesystem_bytes: u64,
) -> Result<Unpacked<'a>, DataDirError> {
    unpack_at(
        source,
        archive,
        parent,
        scratch,
        available_bytes,
        filesystem_bytes,
        #[cfg(test)]
        &mut |_| Ok(()),
    )
}

fn unpack_at<'a>(
    source: &ConfinedDir,
    archive: &OsStr,
    parent: &'a ConfinedDir,
    scratch: &str,
    available_bytes: u64,
    filesystem_bytes: u64,
    #[cfg(test)] probe: Probe<'_>,
) -> Result<Unpacked<'a>, DataDirError> {
    let admitted = admit(
        source,
        archive,
        DiskSpace {
            available: available_bytes,
            total: filesystem_bytes,
        },
    )?;
    extract_at(
        admitted,
        source,
        archive,
        parent,
        scratch,
        &AtomicBool::new(false),
        #[cfg(test)]
        probe,
    )
}

/// Extract an admitted archive into an exclusive child of the locked parent.
/// The caller owns the enclosing recovery directory. This function discards
/// its own child on failure.
pub(crate) fn extract<'a>(
    admitted: Admitted,
    source: &ConfinedDir,
    archive: &OsStr,
    parent: &'a ConfinedDir,
    scratch: &str,
    stop: &AtomicBool,
) -> Result<Unpacked<'a>, DataDirError> {
    extract_at(
        admitted,
        source,
        archive,
        parent,
        scratch,
        stop,
        #[cfg(test)]
        &mut |_| Ok(()),
    )
}

fn extract_at<'a>(
    admitted: Admitted,
    source: &ConfinedDir,
    archive: &OsStr,
    parent: &'a ConfinedDir,
    scratch: &str,
    stop: &AtomicBool,
    #[cfg(test)] probe: Probe<'_>,
) -> Result<Unpacked<'a>, DataDirError> {
    check_stop(stop)?;
    let Admitted {
        file,
        opened,
        bytes,
        manifest,
        payload_bytes,
        manifest_digest,
        next,
    } = admitted;
    // The last refusal that leaves no trace: from here on there is scratch.
    let owed = owed(&manifest)?;
    let mut attempt = Scratch::create(parent, scratch, manifest.files.len())?;

    let limits = Limits {
        bytes: bytes.len() as u64,
        files: admission::MAX_ARCHIVE_FILES,
    };
    let written = attempt.fill(
        &file,
        bytes,
        owed,
        next..opened.len(),
        stop,
        #[cfg(test)]
        probe,
    );
    // The reader of the tree parses these rows again. Never hold both.
    drop(manifest);
    let result = written.and_then(|()| {
        check_stop(stop)?;
        let verified = read_expecting(
            &attempt.root,
            limits,
            Some(manifest_digest),
            Some(&mut |_name, _bytes| {
                #[cfg(test)]
                if _name == DATABASE && _bytes > 0 {
                    probe(Point::VerifyWindow(_bytes))?;
                }
                check_stop(stop)
            }),
        )?;
        #[cfg(test)]
        probe(Point::Verified)?;
        check_stop(stop)?;
        let archive_digest = digest_archive(
            &file,
            opened.len(),
            stop,
            #[cfg(test)]
            probe,
        )?;
        attempt.check_root()?;
        source.check_held_entry(archive, &file)?;
        check_unchanged(&file, &opened)?;
        check_stop(stop)?;
        Ok((verified, archive_digest))
    });

    match result {
        Ok((manifest, archive_digest)) => Ok(Unpacked {
            manifest,
            manifest_digest,
            archive_digest,
            payload_bytes,
            scratch: attempt,
        }),
        Err(failure) => Err(match attempt.discard() {
            Ok(()) => failure,
            Err(cleanup) => io::Error::other(format!(
                "{failure}; cleanup of {scratch:?} failed: {cleanup}"
            ))
            .into(),
        }),
    }
}

fn check_stop(stop: &AtomicBool) -> Result<(), DataDirError> {
    if stop.load(Ordering::Relaxed) {
        return Err(refused("packed archive extraction stopped"));
    }
    Ok(())
}

fn digest_archive(
    file: &File,
    length: u64,
    stop: &AtomicBool,
    #[cfg(test)] probe: Probe<'_>,
) -> Result<BlobHash, DataDirError> {
    let mut digest = Sha256::new();
    let mut buffer = vec![0; COPY];
    let mut done = 0;
    while done < length {
        let step = (length - done).min(COPY as u64) as usize;
        read_at(file, &mut buffer[..step], done)?;
        digest.update(&buffer[..step]);
        done += step as u64;
        #[cfg(test)]
        probe(Point::DigestWindow(done))?;
        check_stop(stop)?;
    }
    Ok(BlobHash::from_digest(digest.finalize().into()))
}

/// A file of the layout, without its name: a manifest may have a million.
#[derive(Debug, Clone, Copy)]
enum Leaf {
    Manifest,
    Database,
    Blob(BlobHash),
}

impl Leaf {
    /// The directory that holds it, as the layout names it, and its own name.
    fn path(self) -> (String, String) {
        match self {
            Self::Manifest => (String::new(), MANIFEST.into()),
            Self::Database => (String::new(), DATABASE.into()),
            Self::Blob(hash) => {
                let hex = hash.to_string();
                (format!("blobs/sha256/{}/{}/", &hex[..2], &hex[2..4]), hex)
            }
        }
    }
}

/// The scratch directory of one attempt, and the identity of every entry that
/// the attempt made in it.
#[derive(Debug)]
pub(crate) struct Scratch<'a> {
    parent: &'a ConfinedDir,
    name: String,
    root: ConfinedDir,
    /// By layout name, ending in `/`. A parent's name is a prefix of its
    /// children's, so it sorts before them.
    directories: BTreeMap<String, EntryIdentity>,
    files: Vec<(Leaf, EntryIdentity)>,
}

impl<'a> Scratch<'a> {
    fn create(parent: &'a ConfinedDir, name: &str, rows: usize) -> Result<Self, ConfinedError> {
        let (root, _) = parent.create_dir_owned(name)?;
        Ok(Self {
            parent,
            name: name.into(),
            root,
            directories: BTreeMap::new(),
            // The rows and the manifest.
            files: Vec::with_capacity(rows + 1),
        })
    }

    /// Write the manifest's bytes, the layout's directories and each payload as
    /// the archive's members are read, and sync them.
    fn fill(
        &mut self,
        archive: &File,
        manifest: Vec<u8>,
        owed: BTreeMap<&str, Option<&Row>>,
        members: Range<u64>,
        stop: &AtomicBool,
        #[cfg(test)] probe: Probe<'_>,
    ) -> Result<(), DataDirError> {
        #[cfg(test)]
        probe(Point::Created)?;
        check_stop(stop)?;
        let mut output = self.create_file(Leaf::Manifest)?;
        for chunk in manifest.chunks(COPY) {
            output.write_all(chunk).map_err(ConfinedError::from)?;
            check_stop(stop)?;
        }
        output.sync_all().map_err(ConfinedError::from)?;
        drop((output, manifest));

        // Sorted, so each parent comes before its children.
        for (name, row) in &owed {
            check_stop(stop)?;
            if row.is_none() {
                self.create_dir(name)?;
            }
        }
        walk(
            archive,
            members.start,
            members.end,
            owed,
            |_, row| {
                let Some(row) = row else { return Ok(None) };
                let leaf = if row.name == DATABASE {
                    Leaf::Database
                } else {
                    // Admission held the name to the layout and `owed` the hash to
                    // the name, so this parses.
                    let hash = row.sha256.parse();
                    Leaf::Blob(hash.map_err(|_| refused("a blob is stated under another hash"))?)
                };
                Ok(Some(self.create_file(leaf)?))
            },
            |point| {
                match point {
                    WalkPoint::Header => {}
                    WalkPoint::Member => {
                        #[cfg(test)]
                        probe(Point::Member)?;
                    }
                    WalkPoint::PayloadWindow(_done) => {
                        #[cfg(test)]
                        probe(Point::PayloadWindow(_done))?;
                    }
                }
                check_stop(stop)
            },
        )?;
        self.sync()?;
        #[cfg(test)]
        probe(Point::Written)?;
        Ok(())
    }

    fn check_root(&self) -> Result<(), ConfinedError> {
        self.parent.check_held_dir(self.name.as_ref(), &self.root)
    }

    /// The directory `name` of the layout, `None` for the root. Each component
    /// is opened only as the entry that this attempt made.
    fn open_dir(&self, name: &str) -> Result<Option<ConfinedDir>, ConfinedError> {
        self.check_root()?;
        let mut open: Option<ConfinedDir> = None;
        let mut start = 0;
        for (slash, _) in name.match_indices('/') {
            let component = OsStr::new(&name[start..slash]);
            let identity = *self
                .directories
                .get(&name[..=slash])
                .ok_or_else(|| identity_changed(component))?;
            open = Some(
                open.as_ref()
                    .unwrap_or(&self.root)
                    .open_recorded_dir(component, identity)?,
            );
            start = slash + 1;
        }
        Ok(open)
    }

    /// Create the directory `name`, whose parent this attempt has made.
    fn create_dir(&mut self, name: &str) -> Result<(), ConfinedError> {
        let path = &name[..name.len() - 1];
        let at = path.rfind('/').map_or(0, |slash| slash + 1);
        let parent = self.open_dir(&name[..at])?;
        let (_, identity) = parent
            .as_ref()
            .unwrap_or(&self.root)
            .create_dir_owned(&path[at..])?;
        self.directories.insert(name.into(), identity);
        Ok(())
    }

    fn create_file(&mut self, leaf: Leaf) -> Result<File, ConfinedError> {
        const MODE: Mode = Mode::S_IRUSR.union(Mode::S_IWUSR);
        let (directory, name) = leaf.path();
        let parent = self.open_dir(&directory)?;
        let file = parent
            .as_ref()
            .unwrap_or(&self.root)
            .create_held_file(name.as_ref(), MODE)?;
        // Recorded before anything else can fail.
        self.files.push((leaf, EntryIdentity::of(&file)?));
        ConfinedDir::set_file_mode(&file, MODE)?;
        Ok(file)
    }

    /// Each payload was synced as it was written; this syncs the names.
    fn sync(&self) -> Result<(), ConfinedError> {
        for name in self.directories.keys() {
            if let Some(dir) = self.open_dir(name)? {
                dir.sync()?;
            }
        }
        self.root.sync()?;
        self.parent.sync()
    }

    /// Remove what the attempt made, and the scratch directory once it is empty.
    /// An entry that is no longer the one made stays, with the directories above
    /// it, and is reported.
    pub(crate) fn discard(self) -> Result<(), DataDirError> {
        // A root that was moved or replaced is left whole.
        self.check_root()?;
        let mut failure = None;
        for &(leaf, identity) in self.files.iter().rev() {
            let (directory, name) = leaf.path();
            let removed = self.open_dir(&directory).and_then(|parent| {
                parent
                    .as_ref()
                    .unwrap_or(&self.root)
                    .remove_recorded_file(name.as_ref(), identity)
            });
            match removed {
                Ok(true) => {}
                Ok(false) => {
                    failure.get_or_insert_with(|| identity_changed(name.as_ref()));
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        // Reverse order takes the children before their parents.
        for (name, &identity) in self.directories.iter().rev() {
            let path = &name[..name.len() - 1];
            let at = path.rfind('/').map_or(0, |slash| slash + 1);
            let removed = self.open_dir(&name[..at]).and_then(|parent| {
                parent
                    .as_ref()
                    .unwrap_or(&self.root)
                    .remove_recorded_dir(path[at..].as_ref(), identity)
            });
            if let Err(error) = removed {
                failure.get_or_insert(error);
            }
        }
        let removed = self
            .parent
            .remove_held_dir(self.name.as_ref(), &self.root)
            .and_then(|()| self.parent.sync());
        if let Err(error) = removed {
            failure.get_or_insert(error);
        }
        failure.map_or(Ok(()), |error| Err(error.into()))
    }
}

#[cfg(test)]
mod tests;
