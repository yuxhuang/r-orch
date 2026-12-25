//! E539 admission for an uncompressed packed backup, before extraction.
use super::{ArchiveName, DATABASE, DataDirError, FullManifest, parse, refused};
use crate::{blob::BlobHash, data_dir::backup::blob_name};
use std::{collections::BTreeSet, io};

pub(crate) const MAX_ARCHIVE_FILES: usize = 1_048_576;
pub(crate) const MAX_ARCHIVE_MANIFEST_BYTES: usize = 201_326_592;

/// The two inclusive limits of a packed archive (R80).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveLimit {
    Files,
    ManifestBytes,
}

/// What passed a limit. It travels inside the refusing `io::Error`, so that a
/// caller can report the numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OverLimit {
    pub what: ArchiveLimit,
    pub actual: u64,
    pub limit: u64,
}

impl std::fmt::Display for OverLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            what,
            actual,
            limit,
        } = self;
        match what {
            ArchiveLimit::Files => write!(f, "export refused: the backup has {actual} files")?,
            ArchiveLimit::ManifestBytes => {
                write!(f, "export refused: the backup's manifest is {actual} bytes")?
            }
        }
        write!(
            f,
            " and an export holds at most {limit}; use `orch db backup`"
        )
    }
}

impl std::error::Error for OverLimit {}

/// R85's floor: 5 GiB or 5 percent of the filesystem, whichever is more.
pub(crate) fn floor(filesystem_bytes: u64) -> u64 {
    (5u64 << 30).max(filesystem_bytes.div_ceil(20))
}

/// Refuse oversize exports before creating even an unnamed archive file.
pub(crate) fn check_export(files: usize, manifest_bytes: u64) -> Result<(), DataDirError> {
    let over = |what, actual, limit: usize| OverLimit {
        what,
        actual,
        limit: limit as u64,
    };
    let over = if files > MAX_ARCHIVE_FILES {
        over(ArchiveLimit::Files, files as u64, MAX_ARCHIVE_FILES)
    } else if manifest_bytes > MAX_ARCHIVE_MANIFEST_BYTES as u64 {
        over(
            ArchiveLimit::ManifestBytes,
            manifest_bytes,
            MAX_ARCHIVE_MANIFEST_BYTES,
        )
    } else {
        return Ok(());
    };
    Err(io::Error::other(over).into())
}

/// Admit the manifest bytes from one archive and return its rows, stated
/// payload bytes and digest of the original buffer. Extraction must still
/// verify the payloads and recheck R138's floor plus payload before staging.
pub(crate) fn admit(
    bytes: &[u8],
    archive_bytes: u64,
    available_bytes: u64,
    filesystem_bytes: u64,
) -> Result<(FullManifest, u64, BlobHash), DataDirError> {
    let (manifest, payload) = check_length(bytes, archive_bytes)?;
    let space_overflow = || refused("packed archive free space requirement overflow");
    let floor = floor(filesystem_bytes);
    let rounding = (manifest.files.len() as u64)
        .checked_mul(2 * 4096)
        .ok_or_else(space_overflow)?;
    let required = floor
        .checked_add(payload)
        .and_then(|bytes_needed| bytes_needed.checked_add(bytes.len() as u64))
        .and_then(|bytes_needed| bytes_needed.checked_add(payload))
        .and_then(|bytes_needed| bytes_needed.checked_add(rounding))
        .ok_or_else(space_overflow)?;
    if available_bytes < required {
        return Err(refused(
            "insufficient free space for packed backup extraction and staging",
        ));
    }
    Ok((manifest, payload, digest(bytes)))
}

/// Check the container layout without an extraction space budget.
pub(super) fn check_layout(
    bytes: &[u8],
    archive_bytes: u64,
) -> Result<(FullManifest, u64, BlobHash), DataDirError> {
    let (manifest, payload) = check_length(bytes, archive_bytes)?;
    Ok((manifest, payload, digest(bytes)))
}

fn check_length(bytes: &[u8], archive_bytes: u64) -> Result<(FullManifest, u64), DataDirError> {
    let (manifest, payload) = read_layout(bytes)?;
    let aggregate = payload
        .checked_add(bytes.len() as u64)
        .ok_or_else(|| refused("packed archive payload and manifest size overflow"))?;
    if aggregate > archive_bytes {
        return Err(refused(
            "packed archive is shorter than its payload and manifest",
        ));
    }
    Ok((manifest, payload))
}

/// Admit the manifest layout before an archive exists.
pub(super) fn parse_layout(bytes: &[u8]) -> Result<(FullManifest, u64, BlobHash), DataDirError> {
    let (manifest, payload) = read_layout(bytes)?;
    Ok((manifest, payload, digest(bytes)))
}

fn read_layout(bytes: &[u8]) -> Result<(FullManifest, u64), DataDirError> {
    if bytes.len() > MAX_ARCHIVE_MANIFEST_BYTES {
        return Err(refused(
            "manifest.json exceeds the packed archive byte limit",
        ));
    }
    let manifest = parse::<ArchiveName>(bytes, MAX_ARCHIVE_FILES)?;
    let layout = || refused("manifest.json does not name the packed backup layout");
    let mut names = BTreeSet::new();
    for row in &manifest.files {
        if (row.name != DATABASE && !blob_name(&row.name)) || !names.insert(row.name.as_str()) {
            return Err(layout());
        }
    }
    if !names.contains(DATABASE) {
        return Err(layout());
    }
    drop(names);

    let aggregate_overflow = || refused("packed archive payload and manifest size overflow");
    let payload = manifest
        .files
        .iter()
        .try_fold(0u64, |total, row| total.checked_add(row.size))
        .ok_or_else(aggregate_overflow)?;
    Ok((manifest, payload))
}

/// Taken after a caller's last refusal, which has no use for it.
fn digest(bytes: &[u8]) -> BlobHash {
    #[cfg(test)]
    DIGESTS.set(DIGESTS.get() + 1);
    BlobHash::of(bytes)
}

#[cfg(test)]
thread_local! {
    /// Digests taken on this thread. No result shows one that a refusal threw away.
    static DIGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::MAX_BLOB_BYTES;
    use serde_json::json;
    use std::io::Write as _;

    const BLOB_HASH: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const BLOB: &str =
        "blobs/sha256/ba/78/ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const MIN_FLOOR: u64 = 5 << 30;

    fn document(rows: &[(&str, u64)]) -> Vec<u8> {
        let rows: Vec<_> = rows
            .iter()
            .map(|(name, size)| json!({"name": name, "size": size, "sha256": BLOB_HASH}))
            .collect();
        serde_json::to_vec(&json!({"kind": "full", "schema_version": 11, "files": rows})).unwrap()
    }

    fn refusal(bytes: &[u8], archive: u64, free: u64, total: u64, reason: &str) {
        let error = admit(bytes, archive, free, total).unwrap_err().to_string();
        assert!(error.contains(reason), "{error}");
    }

    #[test]
    fn real_archive_limits_are_inclusive() {
        assert_eq!(MAX_ARCHIVE_FILES, 1_048_576);
        assert_eq!(MAX_ARCHIVE_MANIFEST_BYTES, 201_326_592);
        let mut bytes = Vec::with_capacity(MAX_ARCHIVE_MANIFEST_BYTES + 1);
        write!(
            bytes,
            r#"{{"kind":"full","schema_version":11,"files":[{{"name":"orch.db","size":0,"sha256":"{BLOB_HASH}"}}"#
        )
        .unwrap();
        for row in 1..=MAX_ARCHIVE_FILES {
            if row >= MAX_ARCHIVE_FILES - 1 {
                let end = bytes.len();
                bytes.extend_from_slice(b"]}");
                if row == MAX_ARCHIVE_FILES - 1 {
                    assert_eq!(
                        admit(&bytes, u64::MAX, u64::MAX, 0).unwrap().0.files.len(),
                        row
                    );
                } else {
                    for length in [201_326_591, 201_326_592] {
                        bytes.resize(length, b' ');
                        let free = MIN_FLOOR + length as u64 + (8 << 30);
                        let (parsed, payload, _) = admit(&bytes, length as u64, free, 0).unwrap();
                        assert_eq!(parsed.files.len(), row);
                        assert_eq!(payload, 0);
                    }
                    bytes.push(b'!');
                    refusal(&bytes, u64::MAX, u64::MAX, 0, "archive byte limit");
                }
                bytes.truncate(end);
            }
            let hash = format!("{row:064x}");
            write!(
                bytes,
                r#",{{"name":"blobs/sha256/{}/{}/{hash}","size":0,"sha256":"{hash}"}}"#,
                &hash[..2],
                &hash[2..4],
            )
            .unwrap();
        }
        bytes.extend_from_slice(b"]}");
        refusal(&bytes, u64::MAX, u64::MAX, 0, "more files than");
    }

    #[test]
    fn names_match_the_layout_once_with_exactly_one_database() {
        for name in [
            "",
            "./orch.db",
            "/orch.db",
            "manifest.json",
            "../orch.db",
            "orch.db\0",
            &BLOB[..82],
            &BLOB.replace("/78/", "/79/"),
            &BLOB.replace("/ba/", "/../"),
            &BLOB.to_uppercase(),
        ] {
            refusal(
                &document(&[(DATABASE, 1), (name, 0)]),
                u64::MAX,
                u64::MAX,
                0,
                "backup layout",
            );
        }
        for rows in [
            &[][..],
            &[(BLOB, 0)],
            &[(DATABASE, 1), (DATABASE, 1)],
            &[(DATABASE, 1), (BLOB, 0), (BLOB, 0)],
        ] {
            refusal(&document(rows), u64::MAX, u64::MAX, 0, "backup layout");
        }
        assert!(
            admit(
                &document(&[(DATABASE, 1), (BLOB, 0)]),
                u64::MAX,
                u64::MAX,
                0
            )
            .is_ok()
        );
        refusal(b"[]", u64::MAX, u64::MAX, 0, "not a full backup");
    }

    #[test]
    fn archive_name_limit_counts_decoded_utf8_bytes() {
        assert_eq!(BLOB.len(), 83);
        let bytes = document(&[(DATABASE, 1), (BLOB, 0)]);
        let escaped = String::from_utf8(bytes.clone())
            .unwrap()
            .replace(BLOB, &BLOB.replace('/', r"\u002f"));
        for bytes in [&bytes[..], escaped.as_bytes()] {
            let manifest = admit(bytes, u64::MAX, u64::MAX, 0).unwrap().0;
            assert!(manifest.files.iter().any(|row| row.name == BLOB));
        }
        for name in [
            format!("{BLOB}0"),
            format!("{}{}", &BLOB[..82], 'é'),
            "a".repeat(1 << 20),
        ] {
            let bytes = document(&[(DATABASE, 1), (&name, 0)]);
            refusal(&bytes, u64::MAX, u64::MAX, 0, "not a full backup");
        }
    }

    #[test]
    fn oversized_name_is_refused_during_decoding_before_a_row_exists() {
        let escaped = BLOB.replace('/', r"\u002f");
        for name in [format!("{BLOB}0"), format!("{escaped}\\u0030")] {
            // If the decoder retains the name and continues reading the row, it
            // reaches the invalid size instead of refusing at the name field.
            let row = format!(r#"{{"name":"{name}","size":null,"sha256":"{BLOB_HASH}"}}"#);
            let error =
                serde_json::from_str::<super::super::Object<super::super::Row<ArchiveName>>>(&row)
                    .err()
                    .unwrap();
            assert!(
                error.to_string().starts_with("invalid length 84"),
                "{error}"
            );
            let error = serde_json::from_str::<super::super::Object<super::super::Row>>(&row)
                .err()
                .unwrap();
            assert!(
                error.to_string().starts_with("invalid type: null"),
                "{error}"
            );
        }
    }

    #[test]
    fn directory_reader_sends_long_names_to_its_inventory_check() {
        use super::super::{ConfinedDir, Limits, MANIFEST, read};
        use std::fs;

        let root = tempfile::tempdir().unwrap();
        fs::create_dir_all(root.path().join("blobs/sha256")).unwrap();
        fs::create_dir(root.path().join("repos")).unwrap();
        fs::write(root.path().join(DATABASE), b"").unwrap();
        let name = format!("{BLOB}0");
        let bytes = document(&[(DATABASE, 0), (&name, 0)]);
        fs::write(root.path().join(MANIFEST), bytes).unwrap();
        let error = read(
            &ConfinedDir::open(root.path()).unwrap(),
            Limits {
                bytes: 4096,
                files: 2,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("backup inventory does not match"), "{error}");
    }

    #[test]
    fn payload_cap_and_archive_length_are_inclusive() {
        for size in [0, MAX_BLOB_BYTES - 1, MAX_BLOB_BYTES] {
            let bytes = document(&[(DATABASE, 1 << 27), (BLOB, size)]);
            let payload = (1 << 27) + size;
            let length = payload + bytes.len() as u64;
            refusal(&bytes, length - 1, u64::MAX, 0, "shorter than");
            for archive in [length, length + 1] {
                assert_eq!(admit(&bytes, archive, u64::MAX, 0).unwrap().1, payload);
            }
        }
        let bytes = document(&[(DATABASE, 1), (BLOB, MAX_BLOB_BYTES + 1)]);
        refusal(
            &bytes,
            u64::MAX,
            u64::MAX,
            0,
            "larger than the largest blob",
        );
    }

    #[test]
    fn digest_binds_the_original_manifest_bytes() {
        let bytes = document(&[(DATABASE, 1)]);
        let mut padded = bytes.clone();
        padded.push(b'\n');
        let (parsed, payload, digest) = admit(&bytes, u64::MAX, u64::MAX, 0).unwrap();
        let (_, _, padded_digest) = admit(&padded, u64::MAX, u64::MAX, 0).unwrap();
        assert_eq!(parsed.schema_version, 11);
        assert_eq!(parsed.files[0].name, DATABASE);
        assert_eq!(payload, 1);
        assert_eq!(digest, BlobHash::of(&bytes));
        assert_eq!(padded_digest, BlobHash::of(&padded));
        assert_ne!(digest, padded_digest);
    }

    #[test]
    fn a_short_archive_is_refused_without_a_digest() {
        DIGESTS.set(0);
        // One byte of payload, so this length is one short.
        let bytes = document(&[(DATABASE, 1)]);
        let short = bytes.len() as u64;
        refusal(&bytes, short, u64::MAX, 0, "shorter than");
        let error = check_layout(&bytes, short).unwrap_err().to_string();
        assert!(error.contains("shorter than"), "{error}");
        let bytes = document(&[(DATABASE, u64::MAX)]);
        refusal(&bytes, u64::MAX, u64::MAX, 0, "manifest size overflow");
        assert_eq!(DIGESTS.get(), 0);
    }

    #[test]
    fn short_free_space_is_refused_without_a_digest() {
        DIGESTS.set(0);
        let bytes = document(&[(DATABASE, 1)]);
        let length = bytes.len() as u64 + 1;
        let needed = MIN_FLOOR + length + 1 + 8192;
        refusal(&bytes, length, needed - 1, 0, "insufficient free space");
        let bytes = document(&[(DATABASE, u64::MAX / 2 + 1)]);
        refusal(&bytes, u64::MAX, u64::MAX, 0, "requirement overflow");
        assert_eq!(DIGESTS.get(), 0);
    }

    #[test]
    fn each_success_digests_the_original_bytes_once() {
        DIGESTS.set(0);
        let mut bytes = document(&[(DATABASE, 1)]);
        bytes.push(b'\n');
        let expected = BlobHash::of(&bytes);
        assert_eq!(admit(&bytes, u64::MAX, u64::MAX, 0).unwrap().2, expected);
        assert_eq!(DIGESTS.get(), 1);
        assert_eq!(check_layout(&bytes, u64::MAX).unwrap().2, expected);
        assert_eq!(DIGESTS.get(), 2);
        assert_eq!(parse_layout(&bytes).unwrap().2, expected);
        assert_eq!(DIGESTS.get(), 3);
    }

    #[test]
    fn free_space_uses_both_floor_rules_and_rounds_up() {
        let rows = [
            (DATABASE, 1_048_576),
            (BLOB, 1),
            (
                "blobs/sha256/00/00/0000000000000000000000000000000000000000000000000000000000000001",
                3,
            ),
            (
                "blobs/sha256/00/00/0000000000000000000000000000000000000000000000000000000000000002",
                65_537,
            ),
            (
                "blobs/sha256/00/00/0000000000000000000000000000000000000000000000000000000000000003",
                67_108_864,
            ),
        ];
        let bytes = document(&rows);
        assert_eq!(bytes.len(), 886);
        let archive = 68_223_867;
        for (total, needed, staging_only) in [
            (53_687_091_200, 5_505_196_928, 5_436_932_101),
            (1_000_000_000_000, 50_136_487_808, 50_068_222_981),
            (1_000_000_000_001, 50_136_487_809, 50_068_222_982),
        ] {
            refusal(
                &bytes,
                archive,
                staging_only,
                total,
                "insufficient free space",
            );
            refusal(
                &bytes,
                archive,
                needed - 1,
                total,
                "insufficient free space",
            );
            for free in [needed, needed + 1] {
                assert_eq!(admit(&bytes, archive, free, total).unwrap().1, 68_222_981);
            }
        }
    }

    #[test]
    fn arithmetic_refuses_overflow_and_accepts_exact_u64_maximum() {
        for rows in [
            &[(DATABASE, u64::MAX), (BLOB, 1)][..],
            &[(DATABASE, u64::MAX)],
        ] {
            refusal(
                &document(rows),
                u64::MAX,
                u64::MAX,
                0,
                "payload and manifest size overflow",
            );
        }
        let bytes = document(&[(DATABASE, u64::MAX / 2 + 1)]);
        refusal(
            &bytes,
            u64::MAX,
            u64::MAX,
            0,
            "free space requirement overflow",
        );

        let exact = (u64::MAX - MIN_FLOOR - 8192 - 167) / 2;
        for (payload, passes) in [(exact, true), (exact + 1, false)] {
            let bytes = document(&[(DATABASE, payload)]);
            assert_eq!(bytes.len(), 167);
            if passes {
                assert!(admit(&bytes, u64::MAX, u64::MAX, 0).is_ok());
            } else {
                refusal(
                    &bytes,
                    u64::MAX,
                    u64::MAX,
                    0,
                    "free space requirement overflow",
                );
            }
        }
        let total = u64::MAX;
        let bytes = document(&[(DATABASE, 0)]);
        let needed = 922_337_203_685_477_581 + bytes.len() as u64 + 8192;
        refusal(
            &bytes,
            u64::MAX,
            needed - 1,
            total,
            "insufficient free space",
        );
        assert!(admit(&bytes, u64::MAX, needed, total).is_ok());
    }
}
