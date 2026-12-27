//! The reader of a full backup's `manifest.json`, in the shape E487 agreed: the
//! one `sqlite::backup` writes. Nothing calls it. A copy made before a migration
//! says `database_only` and is refused here (R124).
//!
//! The manifest is data from outside. It is read to the caller's limit, its rows
//! are kept to the caller's count, and no name in it is opened before the whole
//! set has matched the layout. As with [`super::verify`], a pass only reads and is not
//! permission to restore. The database is not opened: that the blobs are the
//! ones it registers (R114) is checked by restore staging.
use super::{
    super::{
        super::{
            DataDirError,
            confined::{ConfinedDir, ConfinedError, FileAccess},
        },
        validate_produced_inventory,
    },
    DATABASE, Entry, Hashing, Kind, VerifyProgress, copy_verifying, refused, verify,
    verify_with_progress,
};
use crate::blob::{BlobHash, MAX_BLOB_BYTES};
use serde::{
    Deserialize,
    de::{
        DeserializeSeed, Deserializer, Error, IgnoredAny, MapAccess, SeqAccess, Visitor,
        value::MapAccessDeserializer,
    },
};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::{fmt, io::Read, marker::PhantomData};

const MANIFEST: &str = "manifest.json";

pub(crate) mod admission;
pub(crate) mod archive;

/// What reading one manifest may hold. The caller states both, inclusive: no
/// number is signed for either.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Bytes of `manifest.json`.
    pub bytes: u64,
    /// Rows of `files`, the database's included.
    pub files: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Row<Name = String> {
    pub name: Name,
    pub size: u64,
    pub sha256: String,
}

/// The schema version and file rows that a full backup's manifest states. The
/// type alone is no proof about any payload: [`read`] returns it after the
/// directory matched it, [`archive::read`] after the archive's members did, and
/// [`admission::admit`] before any payload was read.
#[derive(Debug)]
pub(crate) struct FullManifest {
    pub schema_version: u32,
    pub files: Vec<Row>,
}

impl FullManifest {
    /// The rows as [`super::verify`] and the restore take them.
    pub(crate) fn entries(&self) -> Vec<Entry<'_>> {
        self.files
            .iter()
            .map(|row| Entry {
                name: &row.name,
                size: row.size,
                sha256: &row.sha256,
            })
            .collect()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document<'a> {
    kind: String,
    schema_version: u32,
    /// Left unparsed, so that the rows are read under the caller's count.
    #[serde(borrow)]
    files: &'a RawValue,
}

/// Read the manifest of the full backup at `root` and hold the backup to it: the
/// producer's exact layout, with no shard directory that no row needs, and then
/// [`super::verify`]. The caller keeps the tree stable, as for [`super::verify`].
pub(crate) fn read(root: &ConfinedDir, limits: Limits) -> Result<FullManifest, DataDirError> {
    read_expecting(root, limits, None, None)
}

/// [`read`], and with `admitted` also hold `manifest.json` to the bytes that
/// have that digest, before any name in them is used (R114).
fn read_expecting(
    root: &ConfinedDir,
    limits: Limits,
    admitted: Option<BlobHash>,
    mut progress: Option<&mut VerifyProgress<'_>>,
) -> Result<FullManifest, DataDirError> {
    if let Some(poll) = &mut progress {
        poll(MANIFEST, 0)?;
    }
    let mut input = root
        .open_file(MANIFEST, FileAccess::Untrusted)?
        .take(limits.bytes.saturating_add(1));
    let mut bytes = Vec::new();
    let digest_matches = if let Some(admitted) = admitted {
        let mut hashing = Hashing {
            digest: Sha256::new(),
            output: &mut bytes,
        };
        copy_verifying(input, &mut hashing, MANIFEST, &mut progress)?;
        admitted == BlobHash::from_digest(hashing.digest.finalize().into())
    } else {
        input.read_to_end(&mut bytes).map_err(ConfinedError::from)?;
        true
    };
    if bytes.len() as u64 > limits.bytes {
        return Err(refused("manifest.json is larger than the caller's limit"));
    }
    if !digest_matches {
        return Err(refused("manifest.json is not the admitted one"));
    }
    let manifest_size = bytes.len() as u64;
    let manifest = parse::<String>(&bytes, limits.files)?;
    // Up to 192 MiB, and the checks below build their own sets of the names.
    drop(bytes);
    if let Some(poll) = &mut progress {
        poll(MANIFEST, manifest_size)?;
    }
    validate_produced_inventory(root, manifest.files.iter().map(|row| row.name.as_str()))?;
    if let Some(poll) = &mut progress {
        poll(MANIFEST, manifest_size)?;
    }
    let entries = manifest.entries();
    if progress.is_some() {
        verify_with_progress(
            root,
            Kind::Full,
            manifest.schema_version,
            &entries,
            &mut progress,
        )?;
    } else {
        verify(root, Kind::Full, manifest.schema_version, &entries)?;
    }
    Ok(manifest)
}

fn parse<'de, Name>(bytes: &'de [u8], limit: usize) -> Result<FullManifest, DataDirError>
where
    Name: Deserialize<'de> + Into<String>,
{
    // The parser's own message can repeat text from the file, so it is dropped.
    let malformed = || refused("manifest.json is not a full backup's manifest");
    let Object(document) =
        serde_json::from_slice::<Object<Document<'_>>>(bytes).map_err(|_| malformed())?;
    if document.kind != "full" {
        return Err(malformed());
    }
    let files = Rows::<Name>(limit, PhantomData)
        .deserialize(&mut serde_json::Deserializer::from_str(
            document.files.get(),
        ))
        .map_err(|_| malformed())?
        .ok_or_else(|| refused("manifest.json names more files than the caller's limit"))?;
    // No such blob can be written or read back, so its payload is not read here.
    if files
        .iter()
        .any(|row| row.name != DATABASE && row.size > MAX_BLOB_BYTES)
    {
        return Err(refused("a blob is stated larger than the largest blob"));
    }
    Ok(FullManifest {
        schema_version: document.schema_version,
        files,
    })
}

/// A derived struct also reads from an array of its fields in order, which is not
/// the manifest's shape. This reads an object and nothing else.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Only<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Only<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }

        deserializer.deserialize_map(Only(PhantomData))
    }
}

/// At most this many rows; `None` says that there were more.
struct Rows<Name>(usize, PhantomData<Name>);

impl<'de, Name: Deserialize<'de> + Into<String>> DeserializeSeed<'de> for Rows<Name> {
    type Value = Option<Vec<Row>>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de, Name: Deserialize<'de> + Into<String>> Visitor<'de> for Rows<Name> {
    type Value = Option<Vec<Row>>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the array of file rows")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut rows = Vec::new();
        while let Some(Object(row)) = seq.next_element::<Object<Row<Name>>>()? {
            if rows.len() == self.0 {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                return Ok(None);
            }
            rows.push(Row {
                name: row.name.into(),
                size: row.size,
                sha256: row.sha256,
            });
        }
        Ok(Some(rows))
    }
}

struct ArchiveName(String);

impl<'de> Deserialize<'de> for ArchiveName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct NameVisitor;

        impl Visitor<'_> for NameVisitor {
            type Value = ArchiveName;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a packed archive name of at most 83 bytes")
            }

            fn visit_str<E: Error>(self, name: &str) -> Result<ArchiveName, E> {
                // JSON escapes may use decoder scratch. Check the decoded bytes
                // before copying them into a name owned by the row.
                if name.len() > 83 {
                    return Err(E::invalid_length(name.len(), &self));
                }
                Ok(ArchiveName(name.to_owned()))
            }
        }

        deserializer.deserialize_str(NameVisitor)
    }
}

impl From<ArchiveName> for String {
    fn from(name: ArchiveName) -> Self {
        name.0
    }
}

#[cfg(test)]
mod tests;
