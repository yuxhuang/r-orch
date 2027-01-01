//! The read-only listing of held finishes (D-1). Unlike [`FinishSpool::open`]
//! and a start's replay it makes, removes and syncs nothing.
use super::{
    BlobHash, ConfinedDir, FileAccess, MAX_FINISH_BYTES, SpoolError,
    checked::{ErrorBlob, StoredFinish, decode, oversized_version_for, verify_text},
};
use std::io::Read;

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
