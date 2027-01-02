//! R76, R108 and the first step of R138: whether a backup directory holds
//! exactly what its manifest says, decided before anything is replaced, and the
//! copy of those files that R138's second step makes.
//!
//! No restore is built and no command is connected. [`verify`] only reads. The
//! caller holds the manifest's rows ([`manifest::read`] parses a full backup's),
//! keeps the tree stable and holds no SQLite connection on a file in it. A pass
//! is not permission to restore. The restore that connects this still owes,
//! among the rest of R138:
//!
//! - Before anything is written: R117 on the backup's task ids and on the
//!   project's workspaces.
//!
//! [`verify`] accepts every schema the binary knows, because a pre-migration
//! copy is an older one; `sqlite::restore` migrates the copy it stages.
use super::{
    super::{
        DataDirError,
        confined::{ConfinedDir, FileAccess},
    },
    fixed_entries, invalid, validate_backup_inventory,
};
#[cfg(test)]
use crate::sqlite::restore::cut;
use crate::{blob::BlobHash, sqlite::migrations::SCHEMA_VERSION};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
};

pub(crate) mod manifest;

const DATABASE: &str = "orch.db";
/// SQLite's database header holds `user_version`, big-endian, at offset 60.
const HEADER: usize = 64;
const VERIFY_WINDOW: u64 = 1024 * 1024;

type VerifyProgress<'a> = dyn FnMut(&str, u64) -> Result<(), DataDirError> + 'a;

/// What the manifest says the directory holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// R75: the database, its blobs and the repositories, which 1.1 keeps empty.
    Full,
    /// R124: the copy made before a migration, which holds the database alone.
    DatabaseOnly,
}

/// One manifest row, as the caller holds it. Each is data: no name here is
/// opened as a path.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Entry<'a> {
    pub name: &'a str,
    pub size: u64,
    pub sha256: &'a str,
}

/// Check the backup at `root` against the manifest's schema and file rows: the
/// same set of names, each file a regular one with no other link, each size and
/// SHA-256 as stated, and the database at the stated schema. `manifest.json`
/// must be there and is not read. Nothing is changed, whatever the answer.
pub(crate) fn verify(
    root: &ConfinedDir,
    kind: Kind,
    schema_version: u32,
    files: &[Entry<'_>],
) -> Result<(), DataDirError> {
    verify_with_progress(root, kind, schema_version, files, &mut None)
}

fn verify_with_progress(
    root: &ConfinedDir,
    kind: Kind,
    schema_version: u32,
    files: &[Entry<'_>],
    progress: &mut Option<&mut VerifyProgress<'_>>,
) -> Result<(), DataDirError> {
    if !(1..=SCHEMA_VERSION).contains(&(schema_version as usize)) {
        return Err(refused(format!(
            "schema version {schema_version} is not one this binary knows"
        )));
    }
    match kind {
        Kind::Full => {
            let names: Vec<_> = files.iter().map(|file| file.name.to_owned()).collect();
            validate_backup_inventory(root, &names)?;
        }
        Kind::DatabaseOnly => {
            if !matches!(files, [file] if file.name == DATABASE) {
                return Err(invalid());
            }
            fixed_entries(root, &["manifest.json", DATABASE])?;
            root.check_file("manifest.json", FileAccess::Untrusted)?;
        }
    }
    for file in files {
        if let Some(poll) = progress {
            poll(file.name, 0)?;
        }
        if file.name == DATABASE {
            let input = root.open_file(DATABASE, FileAccess::Untrusted)?;
            let header = read_and_compare_with_progress(input, file, &mut io::sink(), progress)?;
            match header_version(&header) {
                Some(found) if found == schema_version => (),
                Some(found) => {
                    return Err(refused(format!(
                        "the database is at schema version {found}, not the manifest's schema \
                         version {schema_version}"
                    )));
                }
                None => return Err(refused("the database is not at the manifest's schema")),
            }
        } else {
            read_and_compare_with_progress(
                open_blob(root, file)?,
                file,
                &mut io::sink(),
                progress,
            )?;
        }
    }
    Ok(())
}

/// Copy the files that [`verify`] has just accepted from `root` into `into`,
/// each created exclusively and compared with its row again as it is written. A
/// full backup also gets its blob tree and an empty `repos/`. The caller makes
/// `into`, syncs its directories and owns what a failure leaves in it.
pub(crate) fn copy_into(
    root: &ConfinedDir,
    kind: Kind,
    files: &[Entry<'_>],
    into: &ConfinedDir,
) -> Result<(), DataDirError> {
    if kind == Kind::Full {
        {
            #[cfg(test)]
            let change = cut::change("create", || cut::entry(into, "blobs"));
            let blobs = into.create_dir("blobs")?;
            #[cfg(test)]
            drop(change);
            #[cfg(test)]
            let change = cut::change("create", || cut::entry(&blobs, "sha256"));
            blobs.create_dir("sha256")?;
            #[cfg(test)]
            drop(change);
        }
        #[cfg(test)]
        let change = cut::change("create", || cut::entry(into, "repos"));
        into.create_dir("repos")?;
        #[cfg(test)]
        drop(change);
    }
    for file in files {
        let (input, mut output) = if file.name == DATABASE {
            let input = root.open_file(DATABASE, FileAccess::Untrusted)?;
            #[cfg(test)]
            let _change = cut::change("create", || cut::entry(into, DATABASE));
            (input, into.create_file(DATABASE)?)
        } else {
            // `open_blob` holds the stated hash to the name, so it is 64 hex digits.
            let input = open_blob(root, file)?;
            let hex = file.sha256;
            let shard = {
                let blobs = into.open_dir("blobs")?;
                let sha256 = blobs.open_dir("sha256")?;
                #[cfg(test)]
                let change = cut::change("create", || cut::entry(&sha256, &hex[..2]));
                let outer = sha256.ensure_dir(&hex[..2])?;
                #[cfg(test)]
                drop(change);
                #[cfg(test)]
                let change = cut::change("create", || cut::entry(&outer, &hex[2..4]));
                let inner = outer.ensure_dir(&hex[2..4])?;
                #[cfg(test)]
                drop(change);
                inner
            };
            #[cfg(test)]
            let _change = cut::change("create", || cut::entry(&shard, hex));
            (input, shard.create_file(hex)?)
        };
        #[cfg(test)]
        let change = cut::change("write", || cut::held(&output));
        #[cfg(test)]
        if file.name == DATABASE {
            cut::halve(file.size, || cut::held(&output));
        }
        read_and_compare(input, file, &mut output)?;
        #[cfg(test)]
        drop(change);
        #[cfg(test)]
        let change = cut::change("sync", || cut::held(&output));
        output
            .sync_all()
            .map_err(crate::data_dir::confined::ConfinedError::from)?;
        #[cfg(test)]
        drop(change);
    }
    Ok(())
}

/// The staged database has been stamped, but the blob and repository payload
/// must still match the manifest before the staged state can be installed.
pub(crate) fn verify_staged_payload(
    root: &ConfinedDir,
    files: &[Entry<'_>],
) -> Result<(), DataDirError> {
    super::validate_payload_inventory(root, files.iter().map(|file| file.name))?;
    for file in files.iter().filter(|file| file.name != DATABASE) {
        read_and_compare(open_blob(root, file)?, file, &mut io::sink())?;
    }
    Ok(())
}

/// The inventory has matched the name to the layout. The file is still chosen
/// by the parsed hash alone, and a blob's stated hash must be its name.
fn open_blob(root: &ConfinedDir, file: &Entry<'_>) -> Result<File, DataDirError> {
    let hash: BlobHash = file
        .name
        .rsplit('/')
        .next()
        .and_then(|leaf| leaf.parse().ok())
        .ok_or_else(invalid)?;
    let hex = hash.to_string();
    if file.sha256 != hex {
        return Err(refused(format!("blob {hex} is stated under another hash")));
    }
    Ok(root
        .open_dir("blobs")?
        .open_dir("sha256")?
        .open_dir(&hex[..2])?
        .open_dir(&hex[2..4])?
        .open_file(&hex, FileAccess::Untrusted)?)
}

/// Writes to `output` what it hashes, so both are one reading.
struct Hashing<'a, W> {
    digest: Sha256,
    output: &'a mut W,
}

impl<W: Write> Write for Hashing<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        #[cfg(test)]
        let bytes = cut::part(bytes);
        let written = self.output.write(bytes)?;
        self.digest.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

/// Read one file to its stated size and one byte beyond, pass it to `output` and
/// compare. Returns its first bytes, taken from the same reading that was hashed.
fn read_and_compare(
    input: File,
    stated: &Entry<'_>,
    output: &mut impl Write,
) -> Result<Vec<u8>, DataDirError> {
    read_and_compare_with_progress(input, stated, output, &mut None)
}

fn read_and_compare_with_progress(
    input: File,
    stated: &Entry<'_>,
    output: &mut impl Write,
    progress: &mut Option<&mut VerifyProgress<'_>>,
) -> Result<Vec<u8>, DataDirError> {
    let mut input = input.take(stated.size.saturating_add(1));
    let mut header = Vec::with_capacity(HEADER);
    let mut hashing = Hashing {
        digest: Sha256::new(),
        output,
    };
    (&mut input)
        .take(HEADER as u64)
        .read_to_end(&mut header)
        .map_err(crate::data_dir::confined::ConfinedError::from)?;
    let size = copy_verifying(
        header.as_slice().chain(input),
        &mut hashing,
        stated.name,
        progress,
    )?;
    let hash = BlobHash::from_digest(hashing.digest.finalize().into());
    // The name is the layout's: the inventory or the fixed match accepted it.
    if size != stated.size || hash.to_string() != stated.sha256 {
        return Err(refused(format!(
            "{} differs from the manifest in size or SHA-256",
            stated.name
        )));
    }
    Ok(header)
}

/// Bound the bytes read between polls. The database header is replayed from
/// memory in the first window, so its initial read counts toward that window.
fn copy_verifying(
    mut input: impl Read,
    output: &mut impl Write,
    name: &str,
    progress: &mut Option<&mut VerifyProgress<'_>>,
) -> Result<u64, DataDirError> {
    use crate::data_dir::confined::ConfinedError;

    let Some(poll) = progress else {
        return Ok(io::copy(&mut input, output).map_err(ConfinedError::from)?);
    };
    let mut size = 0;
    loop {
        let read =
            io::copy(&mut (&mut input).take(VERIFY_WINDOW), output).map_err(ConfinedError::from)?;
        size += read;
        if read != 0 {
            poll(name, size)?;
        }
        if read < VERIFY_WINDOW {
            return Ok(size);
        }
    }
}

fn header_version(header: &[u8]) -> Option<u32> {
    if !header.starts_with(b"SQLite format 3\0") {
        return None;
    }
    Some(u32::from_be_bytes(header.get(60..HEADER)?.try_into().ok()?))
}

fn refused(reason: impl std::fmt::Display) -> DataDirError {
    DataDirError::InvalidLocation(format!("backup refused: {reason}"))
}

#[cfg(test)]
mod tests;
