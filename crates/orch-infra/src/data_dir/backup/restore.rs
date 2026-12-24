//! R76, R108 and the first step of R138: whether a backup directory holds
//! exactly what its manifest says, decided before anything is replaced.
//!
//! Nothing calls this: no restore is built and no command is connected. It only
//! reads. The caller parses the manifest (the full backup's format is not yet
//! agreed), keeps the tree stable and holds no SQLite connection on a file in
//! it. A pass is not permission to restore. The restore that connects this
//! still owes, among the rest of R138:
//!
//! - Staging: check every file again against the manifest as it is copied, then
//!   `quick_check`, `foreign_key_check` and R117 on the staged database, and
//!   that every blob it names is among the copied ones.
//! - Policy: which older schema a given binary may restore. This accepts every
//!   schema the binary knows, because a pre-migration copy is an older one.
use super::{
    super::{
        DataDirError,
        confined::{ConfinedDir, FileAccess},
    },
    fixed_entries, invalid, validate_backup_inventory,
};
use crate::{blob::BlobHash, sqlite::migrations::SCHEMA_VERSION};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read},
};

const DATABASE: &str = "orch.db";
/// SQLite's database header holds `user_version`, big-endian, at offset 60.
const HEADER: usize = 64;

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
        if file.name == DATABASE {
            let input = root.open_file(DATABASE, FileAccess::Untrusted)?;
            let header = read_and_compare(input, file)?;
            if header_version(&header) != Some(schema_version) {
                return Err(refused("the database is not at the manifest's schema"));
            }
        } else {
            read_and_compare(open_blob(root, file)?, file)?;
        }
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

/// Read one file to its stated size and one byte beyond, and compare. Returns
/// its first bytes, taken from the same reading that was hashed.
fn read_and_compare(input: File, stated: &Entry<'_>) -> Result<Vec<u8>, DataDirError> {
    let mut input = input.take(stated.size.saturating_add(1));
    let mut header = Vec::with_capacity(HEADER);
    let mut digest = Sha256::new();
    let size = (&mut input)
        .take(HEADER as u64)
        .read_to_end(&mut header)
        .and_then(|_| io::copy(&mut header.as_slice().chain(input), &mut digest))
        .map_err(crate::data_dir::confined::ConfinedError::from)?;
    let hash = BlobHash::from_digest(digest.finalize().into());
    // The name is the layout's: the inventory or the fixed match accepted it.
    if size != stated.size || hash.to_string() != stated.sha256 {
        return Err(refused(format!(
            "{} differs from the manifest in size or SHA-256",
            stated.name
        )));
    }
    Ok(header)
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
