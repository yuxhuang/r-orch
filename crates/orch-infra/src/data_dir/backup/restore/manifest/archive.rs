//! The reader of a packed backup (R113, R114). Nothing calls it. [`read`] writes
//! nothing; [`unpack`] makes the same reading into new private scratch.
//!
//! The container is the narrow `ustar` profile of the spec's "Packed archive
//! container": regular files and the layout's directories, with one `pax` `size`
//! record for a member too long for the octal field, since the database has no
//! byte cap. The `tar` crate decodes the header and `pax` fields, each after its
//! raw bytes were held to the profile, which is narrower than what the crate
//! takes (ADR 0037).
//!
//! The members are framed here, under ARCHITECTURE §4.8's exemption (a), no
//! maintained crate fits: the crate's raw iterator takes each length from the
//! base header and so cannot step over a `pax` length, its other iterator reads
//! an extension's body before the caller can check the length, and both accept
//! an archive without its end marker.
use super::{
    super::super::super::{
        DataDirError,
        confined::{ConfinedDir, ConfinedError, FileAccess},
    },
    DATABASE, FullManifest, MANIFEST, Row, admission, refused,
};
use crate::{blob::BlobHash, sqlite::migrations::DiskSpace};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::{File, Metadata},
    io::Write,
    os::unix::fs::{FileExt, MetadataExt},
};
use tar::{Header, PaxExtensions};

pub(crate) mod pack;
pub(crate) mod unpack;

const BLOCK: u64 = 512;
/// Payload bytes held at a time.
const COPY: usize = 1 << 16;
/// The smallest length that the eleven octal digits of `ustar` cannot state.
const OCTAL_END: u64 = 1 << 33;
/// Bytes of container metadata read for one record.
const PAX_LIMIT: u64 = 4096;
/// Two zero blocks, then at most the rest of a 10,240-byte record.
const TRAILER: std::ops::RangeInclusive<u64> = 1024..=10_752;
const FILE: u8 = b'0';
const DIRECTORY: u8 = b'5';
const PAX: u8 = b'x';

/// An archive whose members matched its manifest: each one that the manifest
/// owes was read once, with its stated size and SHA-256, and there is no other.
///
/// That holds for the bytes read through `file`, and says nothing about files
/// extracted from them, which must be verified again (R114). The database's
/// schema and blob registrations are not checked, and this is not permission to
/// restore.
#[derive(Debug)]
pub(crate) struct PackedBackup {
    /// The descriptor that was read.
    pub file: File,
    pub manifest: FullManifest,
    /// Of the manifest member's bytes, which were the ones admitted.
    pub manifest_digest: BlobHash,
    pub payload_bytes: u64,
}

/// One header, with its `pax` length applied.
#[derive(Debug)]
struct Member {
    name: String,
    kind: u8,
    size: u64,
    /// Offset of the first byte after the header.
    data: u64,
}

impl Member {
    /// Where the next header starts, if the archive holds all of this member.
    fn end(&self, length: u64) -> Result<u64, DataDirError> {
        self.size
            .checked_next_multiple_of(BLOCK)
            .and_then(|padded| self.data.checked_add(padded))
            .filter(|end| *end <= length)
            .ok_or_else(truncated)
    }
}

/// Read the packed backup `name` in `dir`, and admit its manifest and the space
/// for it, as [`admission::admit`] says, before any payload is read.
pub(crate) fn read(
    dir: &ConfinedDir,
    name: &OsStr,
    available_bytes: u64,
    filesystem_bytes: u64,
) -> Result<PackedBackup, DataDirError> {
    read_then(dir, name, available_bytes, filesystem_bytes, || {})
}

fn read_then(
    dir: &ConfinedDir,
    name: &OsStr,
    available_bytes: u64,
    filesystem_bytes: u64,
    before_recheck: impl FnOnce(),
) -> Result<PackedBackup, DataDirError> {
    let Admitted {
        file,
        opened,
        bytes,
        manifest,
        payload_bytes,
        manifest_digest,
        next,
    } = open(dir, name, available_bytes, filesystem_bytes)?;
    drop(bytes);
    walk(
        &file,
        next,
        opened.len(),
        owed(&manifest)?,
        |_, _| Ok(None),
        |_| Ok(()),
    )?;

    before_recheck();
    check_unchanged(&file, &opened)?;
    Ok(PackedBackup {
        file,
        manifest,
        manifest_digest,
        payload_bytes,
    })
}

/// An archive held open, its manifest admitted and no payload read.
pub(crate) struct Admitted {
    file: File,
    /// As the file was when it was opened.
    opened: Metadata,
    /// The manifest member's bytes, which were the ones admitted.
    bytes: Vec<u8>,
    manifest: FullManifest,
    payload_bytes: u64,
    manifest_digest: BlobHash,
    /// Offset of the header after the manifest.
    next: u64,
}

/// Admit the held archive's manifest and space before creating any scratch.
pub(crate) fn admit(
    dir: &ConfinedDir,
    name: &OsStr,
    space: DiskSpace,
) -> Result<Admitted, DataDirError> {
    let admitted = open(dir, name, space.available, space.total)?;
    for row in &admitted.manifest.files {
        if row.name != DATABASE && row.name[19..] != row.sha256 {
            return Err(refused("a blob is stated under another hash"));
        }
    }
    Ok(admitted)
}

fn open(
    dir: &ConfinedDir,
    name: &OsStr,
    available_bytes: u64,
    filesystem_bytes: u64,
) -> Result<Admitted, DataDirError> {
    let file = dir.open_file(name, FileAccess::Untrusted)?;
    open_held(file, |bytes, length| {
        admission::admit(bytes, length, available_bytes, filesystem_bytes)
    })
}

type AdmittedLayout = (FullManifest, u64, BlobHash);

fn open_held(
    file: File,
    admit: impl FnOnce(&[u8], u64) -> Result<AdmittedLayout, DataDirError>,
) -> Result<Admitted, DataDirError> {
    let opened = file.metadata().map_err(ConfinedError::from)?;
    let length = opened.len();

    let no_manifest = || refused("manifest.json is not the first member of the packed archive");
    let first = member(&file, 0, length)?.ok_or_else(no_manifest)?;
    if first.name != MANIFEST || first.kind != FILE {
        return Err(no_manifest());
    }
    if first.size > admission::MAX_ARCHIVE_MANIFEST_BYTES as u64 {
        return Err(refused(
            "manifest.json exceeds the packed archive byte limit",
        ));
    }
    let next = first.end(length)?;
    let mut bytes = vec![0; first.size as usize];
    read_at(&file, &mut bytes, first.data)?;
    let (manifest, payload_bytes, manifest_digest) = admit(&bytes, length)?;
    Ok(Admitted {
        file,
        opened,
        bytes,
        manifest,
        payload_bytes,
        manifest_digest,
        next,
    })
}

fn check_staged(file: &File) -> Result<(), DataDirError> {
    let metadata = file.metadata().map_err(ConfinedError::from)?;
    if !metadata.is_file()
        || metadata.uid() != nix::unistd::geteuid().as_raw()
        || metadata.mode() & 0o7777 != 0o600
        || metadata.nlink() != 0
    {
        return Err(refused("the staged archive is not an unnamed private file"));
    }
    Ok(())
}

fn read_staged(file: &File, expected_digest: BlobHash) -> Result<(), DataDirError> {
    check_staged(file)?;
    let Admitted {
        file,
        opened,
        bytes,
        manifest,
        manifest_digest,
        next,
        ..
    } = open_held(
        file.try_clone().map_err(ConfinedError::from)?,
        admission::check_layout,
    )?;
    drop(bytes);
    if manifest_digest != expected_digest {
        return Err(refused(
            "the staged archive manifest differs from the backup manifest",
        ));
    }
    walk(
        &file,
        next,
        opened.len(),
        owed(&manifest)?,
        |_, _| Ok(None),
        |_| Ok(()),
    )?;
    check_unchanged(&file, &opened)
}

enum WalkPoint {
    Header,
    Member,
    PayloadWindow(u64),
}

/// Read every member from `at` to the end of the archive, and hold the members
/// to `owed`, each once. `output` is asked for each one under the name that the
/// manifest or the layout gave it, never the header's, and a file that it
/// returns receives that member's payload as it is hashed.
fn walk(
    file: &File,
    mut at: u64,
    length: u64,
    mut owed: BTreeMap<&str, Option<&Row>>,
    mut output: impl FnMut(&str, Option<&Row>) -> Result<Option<File>, DataDirError>,
    mut progress: impl FnMut(WalkPoint) -> Result<(), DataDirError>,
) -> Result<(), DataDirError> {
    let mut buffer = vec![0; COPY];
    loop {
        progress(WalkPoint::Header)?;
        let Some(found) = member(file, at, length)? else {
            break;
        };
        let (name, row) = owed.remove_entry(found.name.as_str()).ok_or_else(|| {
            refused("the packed archive holds an entry the manifest does not owe, or one twice")
        })?;
        let wrong_kind = || refused("a packed archive entry is not the kind the layout states");
        match row {
            None if found.kind == DIRECTORY && found.size == 0 => {
                output(name, None)?;
            }
            Some(row) if found.kind == FILE => {
                progress(WalkPoint::Member)?;
                let into = output(name, Some(row))?;
                verify_payload(file, &found, row, length, &mut buffer, into, |done| {
                    progress(WalkPoint::PayloadWindow(done))
                })?;
            }
            _ => return Err(wrong_kind()),
        }
        at = found.end(length)?;
    }
    if !owed.is_empty() {
        return Err(refused(
            "the packed archive lacks a member that its manifest owes",
        ));
    }
    check_trailer(file, at, length)
}

fn check_unchanged(file: &File, opened: &Metadata) -> Result<(), DataDirError> {
    let closing = file.metadata().map_err(ConfinedError::from)?;
    if stamp(opened) != stamp(&closing) {
        return Err(refused("the packed archive changed while it was read"));
    }
    Ok(())
}

/// Every member due after the manifest: a file with its row, or a directory of
/// the layout. The names borrow from the rows, which admission has held to the
/// layout, each once.
fn owed(manifest: &FullManifest) -> Result<BTreeMap<&str, Option<&Row>>, DataDirError> {
    let mut owed: BTreeMap<&str, Option<&Row>> = ["blobs/", "blobs/sha256/", "repos/"]
        .into_iter()
        .map(|name| (name, None))
        .collect();
    for row in &manifest.files {
        if row.name != DATABASE {
            // `blobs/sha256/ab/cd/<hash>`: its two shards, then the leaf.
            if row.name[19..] != row.sha256 {
                return Err(refused("a blob is stated under another hash"));
            }
            owed.insert(&row.name[..16], None);
            owed.insert(&row.name[..19], None);
        }
        owed.insert(&row.name, Some(row));
    }
    Ok(owed)
}

fn verify_payload(
    file: &File,
    found: &Member,
    row: &Row,
    length: u64,
    buffer: &mut [u8],
    mut output: Option<File>,
    mut progress: impl FnMut(u64) -> Result<(), DataDirError>,
) -> Result<(), DataDirError> {
    let differs = || {
        // The name is the layout's: admission accepted it.
        refused(format!(
            "{} differs from the manifest in size or SHA-256",
            row.name
        ))
    };
    if found.size != row.size {
        return Err(differs());
    }
    found.end(length)?;
    let mut digest = Sha256::new();
    let mut done = 0;
    while done < found.size {
        let step = (found.size - done).min(buffer.len() as u64) as usize;
        read_at(file, &mut buffer[..step], found.data + done)?;
        if let Some(output) = &mut output {
            output
                .write_all(&buffer[..step])
                .map_err(ConfinedError::from)?;
        }
        digest.update(&buffer[..step]);
        done += step as u64;
        progress(done)?;
    }
    if BlobHash::from_digest(digest.finalize().into()).to_string() != row.sha256 {
        return Err(differs());
    }
    if let Some(output) = output {
        output.sync_all().map_err(ConfinedError::from)?;
    }
    Ok(())
}

/// The header at `at`, or `None` at the first zero block. A file that ends
/// without one is truncated.
fn member(file: &File, at: u64, length: u64) -> Result<Option<Member>, DataDirError> {
    let Some(header) = block(file, at, length)? else {
        return Ok(None);
    };
    let first = parse_header(&header, at)?;
    if first.kind != PAX {
        return Ok(Some(first));
    }

    let extension =
        || refused("a pax record is not the one size record of a member too long for ustar");
    if first.size > PAX_LIMIT {
        return Err(extension());
    }
    let next = first.end(length)?;
    let mut record = vec![0; first.size as usize];
    read_at(file, &mut record, first.data)?;
    let size = pax_size(&record).ok_or_else(extension)?;
    let header = block(file, next, length)?.ok_or_else(extension)?;
    let mut member = parse_header(&header, next)?;
    if member.kind != FILE {
        return Err(extension());
    }
    member.size = size;
    Ok(Some(member))
}

fn block(file: &File, at: u64, length: u64) -> Result<Option<[u8; BLOCK as usize]>, DataDirError> {
    if at.checked_add(BLOCK).is_none_or(|end| end > length) {
        return Err(truncated());
    }
    let mut block = [0; BLOCK as usize];
    read_at(file, &mut block, at)?;
    Ok(block.iter().any(|byte| *byte != 0).then_some(block))
}

fn parse_header(bytes: &[u8; BLOCK as usize], at: u64) -> Result<Member, DataDirError> {
    let malformed = || refused("a packed archive header is not a narrow ustar header");
    let header = Header::from_byte_slice(bytes);
    // The magic with its version, and no `prefix`: no layout name needs one.
    let ustar = header
        .as_ustar()
        .filter(|ustar| ustar.prefix.iter().all(|byte| *byte == 0))
        .ok_or_else(malformed)?;
    // `set_cksum` writes the crate's unsigned sum of this header's bytes.
    let mut summed = header.clone();
    summed.set_cksum();
    if !octal_field(&ustar.cksum)
        || header.cksum().map_err(|_| malformed())? != summed.cksum().map_err(|_| malformed())?
    {
        return Err(malformed());
    }
    let [kind] = ustar.typeflag;
    if !matches!(kind, FILE | DIRECTORY | PAX) {
        return Err(refused(
            "the packed archive holds a link, a special file or an extension",
        ));
    }
    if !octal_field(&ustar.size) {
        return Err(malformed());
    }
    // An `x` header names no member, and its name is ignored.
    let name = if kind == PAX {
        String::new()
    } else {
        std::str::from_utf8(&header.path_bytes())
            .map_err(|_| malformed())?
            .to_owned()
    };
    Ok(Member {
        name,
        kind,
        size: header.entry_size().map_err(|_| malformed())?,
        data: at + BLOCK,
    })
}

/// One or more octal digits from the field's first byte, then one or more NULs
/// or spaces to its end. The crate would also take a sign, leading blanks,
/// base-256 and anything after the first NUL.
fn octal_field(field: &[u8]) -> bool {
    let digits = field
        .iter()
        .take_while(|byte| matches!(byte, b'0'..=b'7'))
        .count();
    let rest = &field[digits..];
    digits > 0 && !rest.is_empty() && rest.iter().all(|byte| matches!(byte, 0 | b' '))
}

/// The value of `<record length> size=<bytes>\n`, when that is the whole set and
/// `ustar` could not have stated it.
fn pax_size(record: &[u8]) -> Option<u64> {
    // The crate takes a signed length and a last record without its newline, and
    // stops at an empty line, so what it would not see is refused first.
    let line = record.strip_suffix(b"\n")?;
    if line.contains(&b'\n') || !line.first().is_some_and(u8::is_ascii_digit) {
        return None;
    }
    // The crate holds the record length to the line's length plus its newline.
    let entry = PaxExtensions::new(record).next()?.ok()?;
    let value = entry.value().ok()?;
    if entry.key_bytes() != b"size" || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().filter(|size| *size >= OCTAL_END)
}

/// `at` is the first zero block.
fn check_trailer(file: &File, at: u64, length: u64) -> Result<(), DataDirError> {
    let malformed = || refused("the end of the packed archive is not two zero blocks and zeros");
    let trailer = length - at;
    if !TRAILER.contains(&trailer) || !trailer.is_multiple_of(BLOCK) {
        return Err(malformed());
    }
    for next in (at..length).step_by(BLOCK as usize) {
        if block(file, next, length)?.is_some() {
            return Err(malformed());
        }
    }
    Ok(())
}

/// What a write to the file or a change of its length would alter. The held
/// descriptor keeps it the same file.
fn stamp(metadata: &Metadata) -> [i64; 5] {
    [
        metadata.len() as i64,
        metadata.mtime(),
        metadata.mtime_nsec(),
        metadata.ctime(),
        metadata.ctime_nsec(),
    ]
}

/// The callers have held the range to the length the file had when opened.
fn read_at(file: &File, buffer: &mut [u8], at: u64) -> Result<(), DataDirError> {
    file.read_exact_at(buffer, at)
        .map_err(|error| ConfinedError::from(error).into())
}

fn truncated() -> DataDirError {
    refused("the packed archive is truncated")
}

#[cfg(test)]
mod tests;
