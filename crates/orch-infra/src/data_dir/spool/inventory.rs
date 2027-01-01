//! The read-only listing of held finishes (D-1). Unlike [`FinishSpool::open`]
//! and a start's replay it makes, removes and syncs nothing.
use super::{
    BlobHash, ConfinedDir, FileAccess, MAX_FINISH_BYTES, SpoolError,
    checked::{ErrorBlob, StoredFinish, decode, oversized_version_for, verify_text},
};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read},
    os::unix::ffi::OsStrExt,
};

/// What `spool/finish/` holds, by what R129's check says of each entry.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SpoolInventory {
    /// The project and run of each record that passes, in file-name order.
    pub valid: Vec<(String, String)>,
    /// Entries whose name, size, form, checksum or error object fails.
    pub failed_check: u64,
    /// Entries that cannot be read or judged: links, other file types, an
    /// unsupported version.
    pub unreadable: u64,
}

/// An absent directory holds nothing. `Err` means that it could not be listed.
pub fn inventory(root: &ConfinedDir) -> Result<SpoolInventory, SpoolError> {
    let mut found = SpoolInventory::default();
    let Some(spool) = root.open_dir_if_present("spool")? else {
        return Ok(found);
    };
    let Some(finish) = spool.open_dir_if_present("finish")? else {
        return Ok(found);
    };
    // Where the objects cannot be opened, a record that names one fails.
    let objects = spool
        .open_dir_if_present("error-blobs")
        .ok()
        .flatten()
        .and_then(|errors| errors.open_dir_if_present("objects").ok().flatten());
    for name in finish.list()? {
        let Some(name) = name.to_str().filter(|n| n.parse::<BlobHash>().is_ok()) else {
            found.failed_check += 1;
            continue;
        };
        match check(&finish, objects.as_ref(), name) {
            Ok(Some(ids)) => found.valid.push(ids),
            Ok(None) | Err(SpoolError::InvalidBlob) => found.failed_check += 1,
            Err(_) => found.unreadable += 1,
        }
    }
    Ok(found)
}

/// A digest of the name and bytes of every entry of `spool/finish/`, so that two
/// looks can be held against each other. An entry that cannot be read counts by
/// its name alone.
///
/// `spool/error-blobs/` is not read here, which would have no bound but its
/// size. [`inventory`] holds each object that a record names to the size and
/// hash that the record states, so a changed object fails that record and the
/// listing tells. Not covered: an object that no record names, and one whose
/// record fails its check already.
pub fn fingerprint(root: &ConfinedDir) -> Result<[u8; 32], SpoolError> {
    let mut digest = Sha256::new();
    let finish = match root.open_dir_if_present("spool")? {
        Some(spool) => spool.open_dir_if_present("finish")?,
        None => None,
    };
    if let Some(finish) = finish {
        let mut names = finish.list()?;
        names.sort();
        for name in names {
            digest.update((name.len() as u64).to_be_bytes());
            digest.update(name.as_bytes());
            let read = finish
                .open_file(&name, FileAccess::Untrusted)
                .ok()
                .and_then(|mut file| {
                    // Streamed: an entry that fails its check may be any size.
                    let mut bytes = Sha256::new();
                    io::copy(&mut file, &mut bytes).ok()?;
                    Some(bytes.finalize())
                });
            match read {
                Some(bytes) => {
                    digest.update([1]);
                    digest.update(bytes);
                }
                None => digest.update([0]),
            }
        }
    }
    Ok(digest.finalize().into())
}

/// The project and run of the record `name`, or `None` where it fails its check.
fn check(
    finish: &ConfinedDir,
    objects: Option<&ConfinedDir>,
    name: &str,
) -> Result<Option<(String, String)>, SpoolError> {
    let mut bytes = Vec::new();
    finish
        .open_file(name, FileAccess::Untrusted)?
        .take(MAX_FINISH_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_FINISH_BYTES {
        oversized_version_for(&bytes, 3)?;
        return Ok(None);
    }
    let (project, run, error): (_, _, Option<ErrorBlob>) = match decode(name, &bytes)? {
        StoredFinish::Damaged => return Ok(None),
        StoredFinish::Legacy(f) => (f.project, f.run, None),
        StoredFinish::V2(f) => (f.project, f.run, f.error),
        StoredFinish::V3(f) => (f.facts.project, f.facts.run, f.facts.error),
    };
    if let Some(blob) = error {
        let mut object = objects
            .ok_or(SpoolError::InvalidBlob)?
            .open_file(&blob.hash, FileAccess::Untrusted)
            .map_err(|_| SpoolError::InvalidBlob)?;
        verify_text(&mut object, &blob)?;
    }
    Ok(Some((project, run)))
}

#[cfg(test)]
mod tests;
