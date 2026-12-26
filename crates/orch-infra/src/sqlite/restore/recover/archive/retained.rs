//! Verify the retained backup's bytes under the destination lock.
use super::record;
use crate::{
    blob::{BlobHash, MAX_BLOB_BYTES},
    data_dir::{
        backup::{
            match_fixed,
            restore::manifest::{
                Row,
                admission::{MAX_ARCHIVE_FILES, MAX_ARCHIVE_MANIFEST_BYTES},
            },
        },
        confined::{ConfinedDir, FileAccess},
    },
    sqlite::{
        Result, SqliteError,
        migrations::SCHEMA_VERSION,
        restore::{
            GENERATION, hash_database_file,
            marker::{MEMBERS, archive::ArchiveMarker},
            read_generation_file,
            recover::{refused, scratch},
        },
    },
};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fmt,
    fs::File,
    io::{self, Read},
    marker::PhantomData,
};

const DATABASE: &str = "orch.db";
const MANIFEST: &str = "manifest.json";
const HEADER: usize = 64;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    kind: String,
    schema_version: u32,
    #[serde(deserialize_with = "bounded_rows")]
    files: Vec<Row>,
}

// Derived structs also accept a sequence. The full backup format uses objects.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct MapOnly<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for MapOnly<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a manifest object")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(MapOnly(PhantomData))
    }
}

fn bounded_rows<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<Row>, D::Error> {
    struct Rows;

    impl<'de> Visitor<'de> for Rows {
        type Value = Vec<Row>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a bounded array of manifest rows")
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut input: A,
        ) -> std::result::Result<Vec<Row>, A::Error> {
            let mut rows = Vec::new();
            while rows.len() < MAX_ARCHIVE_FILES {
                let Some(Object(row)) = input.next_element()? else {
                    return Ok(rows);
                };
                rows.push(row);
            }
            if input.next_element::<de::IgnoredAny>()?.is_some() {
                return Err(de::Error::custom("too many manifest rows"));
            }
            Ok(rows)
        }
    }
    deserializer.deserialize_seq(Rows)
}

pub(super) fn verify_input(scratch_dir: &ConfinedDir, marker: &ArchiveMarker) -> Result<Manifest> {
    let input = scratch(scratch_dir, record::INPUT)?
        .ok_or_else(|| refused("the retained input is missing"))?;
    let manifest = read_manifest(
        input.open_file_no_mount(MANIFEST, FileAccess::Untrusted)?,
        marker.common().manifest_sha256,
        MAX_ARCHIVE_MANIFEST_BYTES,
    )?;
    verify_payload(&input, &manifest)?;
    Ok(manifest)
}

fn read_manifest(file: File, expected: &str, limit: usize) -> Result<Manifest> {
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(refused(
            "the retained input's manifest is larger than its bound",
        ));
    }
    if BlobHash::of(&bytes).to_string() != expected {
        return Err(refused("the retained input's manifest is not the marker's"));
    }
    let Object(manifest): Object<Manifest> =
        serde_json::from_slice(&bytes).map_err(|_| invalid_input())?;
    if manifest.kind != "full"
        || !(1..=SCHEMA_VERSION).contains(&(manifest.schema_version as usize))
    {
        return Err(invalid_input());
    }
    Ok(manifest)
}

fn invalid_input() -> SqliteError {
    refused("the retained input does not match its manifest")
}

fn verify_payload(input: &ConfinedDir, manifest: &Manifest) -> Result<()> {
    let mut database_row = None;
    for row in &manifest.files {
        if row.name == DATABASE && database_row.replace(row).is_some() {
            return Err(invalid_input());
        }
    }
    let database_row = database_row.ok_or_else(invalid_input)?;
    match_fixed(input, &[MANIFEST, DATABASE, "blobs", "repos"]).map_err(|_| invalid_input())?;
    match_fixed(&input.open_dir_no_mount("repos")?, &[]).map_err(|_| invalid_input())?;
    verify_blobs(input, manifest)?;

    let database = input.open_file_no_mount(DATABASE, FileAccess::Untrusted)?;
    let mut header = [0; HEADER];
    verify_file(database, database_row, &mut header)?;
    if !header.starts_with(b"SQLite format 3\0")
        || header[60..] != manifest.schema_version.to_be_bytes()
    {
        return Err(invalid_input());
    }
    Ok(())
}

pub(super) fn hash_member_database(parent: &ConfinedDir) -> Result<String> {
    hash_database_file(parent.open_file_no_mount(DATABASE, FileAccess::Untrusted)?)
}

pub(super) fn read_member_generation(parent: &ConfinedDir) -> Result<String> {
    read_generation_file(parent.open_file_no_mount(GENERATION, FileAccess::Untrusted)?)
}

/// Check the installed or staged directory payloads against the retained manifest.
pub(super) fn verify_swap_directories<'a>(
    parent: impl Fn(usize) -> Result<&'a ConfinedDir>,
    marker: &ArchiveMarker,
    manifest: &Manifest,
) -> Result<()> {
    if !marker.common().staged[3] {
        return Err(refused("an archive swap requires the full backup layout"));
    }
    verify_blobs(parent(3)?, manifest)?;
    for index in [4, 5] {
        let name = MEMBERS[index].name;
        match_fixed(&parent(index)?.open_dir_no_mount(name)?, &[]).map_err(|error| {
            refused(format_args!(
                "archive transfer {name} emptiness check failed: {error}"
            ))
        })?;
    }
    Ok(())
}

/// Verify the whole blob tree under the member's current parent against the
/// retained manifest. The staged database may differ from the retained one.
fn verify_blobs(parent: &ConfinedDir, manifest: &Manifest) -> Result<()> {
    let mut shards = BTreeMap::<_, BTreeMap<_, BTreeMap<_, _>>>::new();
    for row in &manifest.files {
        if row.name == DATABASE {
            continue;
        }
        let hash: BlobHash = row.sha256.parse().map_err(|_| invalid_input())?;
        let hex = hash.to_string();
        if row.size > MAX_BLOB_BYTES
            || row.sha256 != hex
            || row.name != format!("blobs/sha256/{}/{}/{hex}", &hex[..2], &hex[2..4])
        {
            return Err(invalid_input());
        }
        if shards
            .entry(&row.sha256[..2])
            .or_default()
            .entry(&row.sha256[2..4])
            .or_default()
            .insert(row.sha256.as_str(), row)
            .is_some()
        {
            return Err(invalid_input());
        }
    }
    let blobs = parent.open_dir_no_mount("blobs")?;
    match_fixed(&blobs, &["sha256"]).map_err(|_| invalid_input())?;
    let hashes = blobs.open_dir_no_mount("sha256")?;
    match_fixed(&hashes, &shards.keys().copied().collect::<Vec<_>>())
        .map_err(|_| invalid_input())?;
    for (ab, children) in shards {
        let first = hashes.open_dir_no_mount(ab)?;
        match_fixed(&first, &children.keys().copied().collect::<Vec<_>>())
            .map_err(|_| invalid_input())?;
        for (cd, leaves) in children {
            let second = first.open_dir_no_mount(cd)?;
            match_fixed(&second, &leaves.keys().copied().collect::<Vec<_>>())
                .map_err(|_| invalid_input())?;
            for (hash, row) in leaves {
                let file = second.open_file_no_mount(hash, FileAccess::Untrusted)?;
                verify_file(file, row, &mut [])?;
            }
        }
    }

    Ok(())
}

fn verify_file(file: File, row: &Row, prefix: &mut [u8]) -> Result<()> {
    let mut file = file.take(row.size.saturating_add(1));
    if let Err(error) = file.read_exact(prefix) {
        return Err(if error.kind() == io::ErrorKind::UnexpectedEof {
            invalid_input()
        } else {
            error.into()
        });
    }
    let mut digest = Sha256::new();
    digest.update(&*prefix);
    let size = prefix.len() as u64 + io::copy(&mut file, &mut digest)?;
    if size != row.size || BlobHash::from_digest(digest.finalize().into()).to_string() != row.sha256
    {
        return Err(invalid_input());
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn manifest_uses_the_digest_matched_buffer_and_enforces_the_byte_limit() {
        let original = br#"{"kind":"full","schema_version":1,"files":[]}"#;
        let replacement = br#"{"kind":"full","schema_version":2,"files":[]}"#;
        let expected = BlobHash::of(original).to_string();
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(MANIFEST);
        fs::write(&path, original).unwrap();
        let dir = ConfinedDir::open(temp.path()).unwrap();
        let open = || {
            dir.open_file_no_mount(MANIFEST, FileAccess::Untrusted)
                .unwrap()
        };
        let held = open();
        fs::rename(&path, temp.path().join("prior")).unwrap();
        fs::write(&path, replacement).unwrap();

        let manifest = read_manifest(held, &expected, original.len()).unwrap();
        assert_eq!(manifest.schema_version, 1);
        assert_eq!(
            read_manifest(open(), &expected, original.len())
                .err()
                .unwrap()
                .to_string(),
            refused("the retained input's manifest is not the marker's").to_string(),
        );
        assert_eq!(
            read_manifest(
                open(),
                &BlobHash::of(replacement).to_string(),
                original.len() - 1
            )
            .err()
            .unwrap()
            .to_string(),
            refused("the retained input's manifest is larger than its bound").to_string(),
        );
    }
}
