//! Inactive manifest checks over synthetic streams. The reader and the trusted
//! format inventory belong to the eventual export consumer.

use std::collections::HashMap;
use std::io;

use sha2::{Digest, Sha256};

use crate::blob::BlobHash;
use crate::import::export_chunks::{BlobChunks, CHUNK_BYTES, InvalidExportBlob};

use super::roundtrip::{BlobEntry, ChunkTransferError, check_inventory_step};

const BLOBS: &str = "blobs";
const CHUNKS: &str = "export_blob_chunks";

struct Manifest<'a> {
    project: &'a str,
    format: u32,
    schema: u32,
    tables: &'a [TableManifest<'a>],
    blob_count: u64,
    blob_bytes: u64,
}

struct TableManifest<'a> {
    name: &'a str,
    count: u64,
    digest: &'a str,
}

/// Supplied by trusted code. The inventory lists the ordinary portable tables;
/// the checker always adds the blob inventory table. No name comes from a file.
struct Policy {
    format: u32,
    schema: u32,
    tables: &'static [&'static str],
    max_rows_per_table: u64,
    max_row_bytes: usize,
    max_blob_bytes: u64,
}

struct Row<'a, T> {
    project: &'a str,
    // Bytes from the synthetic reader, framed independently of the manifest.
    bytes: &'a [u8],
    value: T,
}

struct Chunk<'a> {
    hash: BlobHash,
    number: i64,
    bytes: &'a [u8],
}

#[derive(Debug, PartialEq, Eq)]
enum DigestState {
    NotVerified,
}

#[derive(Debug, PartialEq, Eq)]
#[must_use]
struct CountsAndCompleteness {
    digest_state: DigestState,
}

#[derive(Debug, thiserror::Error)]
enum Refusal {
    #[error("expected one export manifest")]
    ManifestCount,
    #[error("export manifest names a different project")]
    ManifestProject,
    #[error("export manifest format or schema is unsupported")]
    Version,
    #[error("export manifest names a table outside the portable inventory")]
    UnexpectedTable,
    #[error("export manifest repeats table {0}")]
    DuplicateTable(&'static str),
    #[error("export manifest omits table {0}")]
    MissingTable(&'static str),
    #[error("export manifest digest for {0} is invalid")]
    DigestSyntax(&'static str),
    #[error("export manifest count or size exceeds the limit for {0}")]
    Limit(&'static str),
    #[error("export stream read failed for {table}")]
    Read {
        table: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("export row in {0} belongs to a different project")]
    RowProject(&'static str),
    #[error("export table {0} ended before its declared count")]
    Short(&'static str),
    #[error("export table {0} exceeded its declared count")]
    Excess(&'static str),
    #[error("synthetic digest disagrees for export table {0}")]
    SyntheticDigest(&'static str),
    #[error("export manifest blob count disagrees with the blob row count")]
    BlobCount,
    #[error("export manifest blob byte total disagrees with the blob rows")]
    BlobBytes,
    #[error("export blob byte total overflowed")]
    BlobOverflow,
    #[error(transparent)]
    Blob(#[from] ChunkTransferError),
}

struct TableFacts {
    count: u64,
    digest: BlobHash,
}

/// Each source returns None only at a clean end. An interrupted source must
/// return an error, including when it has delivered exactly the declared rows.
fn check_project<'a>(
    policy: &Policy,
    project: &str,
    manifests: &[Manifest<'_>],
    mut read_row: impl FnMut(&'static str) -> io::Result<Option<Row<'a, ()>>>,
    mut read_blob: impl FnMut() -> io::Result<Option<Row<'a, BlobEntry>>>,
    mut read_chunk: impl FnMut() -> io::Result<Option<Chunk<'a>>>,
) -> Result<CountsAndCompleteness, Refusal> {
    let [manifest] = manifests else {
        return Err(Refusal::ManifestCount);
    };
    if manifest.project != project {
        return Err(Refusal::ManifestProject);
    }
    if (manifest.format, manifest.schema) != (policy.format, policy.schema) {
        return Err(Refusal::Version);
    }
    if manifest.blob_bytes > policy.max_blob_bytes {
        return Err(Refusal::Limit(BLOBS));
    }
    let tables = check_manifest_tables(policy, manifest)?;
    if tables[BLOBS].count != manifest.blob_count {
        return Err(Refusal::BlobCount);
    }

    for &table in policy.tables {
        check_rows(
            table,
            &tables[table],
            project,
            policy.max_row_bytes,
            || read_row(table),
            |()| Ok(()),
        )?;
    }

    let mut previous = None;
    let mut total = 0u64;
    check_rows(
        BLOBS,
        &tables[BLOBS],
        project,
        policy.max_row_bytes,
        &mut read_blob,
        |entry| {
            check_inventory_step(previous, entry.hash)?;
            previous = Some(entry.hash);
            total = total
                .checked_add(entry.length)
                .ok_or(Refusal::BlobOverflow)?;
            if total > manifest.blob_bytes {
                return Err(Refusal::BlobBytes);
            }
            check_blob(entry, &mut read_chunk)
        },
    )?;
    if total != manifest.blob_bytes {
        return Err(Refusal::BlobBytes);
    }
    if read_chunk().map_err(read_error(CHUNKS))?.is_some() {
        return Err(ChunkTransferError::ExtraRows.into());
    }

    // The row representation is synthetic until the canonical encoding and
    // order are pinned. This result carries no digest-verification capability.
    Ok(CountsAndCompleteness {
        digest_state: DigestState::NotVerified,
    })
}

fn check_manifest_tables(
    policy: &Policy,
    manifest: &Manifest<'_>,
) -> Result<HashMap<&'static str, TableFacts>, Refusal> {
    let mut tables = HashMap::new();
    for entry in manifest.tables {
        let table = policy
            .tables
            .iter()
            .copied()
            .chain([BLOBS])
            .find(|&table| table == entry.name)
            .ok_or(Refusal::UnexpectedTable)?;
        if tables.contains_key(table) {
            return Err(Refusal::DuplicateTable(table));
        }
        if entry.count > policy.max_rows_per_table {
            return Err(Refusal::Limit(table));
        }
        let digest = entry
            .digest
            .parse()
            .map_err(|_| Refusal::DigestSyntax(table))?;
        tables.insert(
            table,
            TableFacts {
                count: entry.count,
                digest,
            },
        );
    }
    for table in policy.tables.iter().copied().chain([BLOBS]) {
        if !tables.contains_key(table) {
            return Err(Refusal::MissingTable(table));
        }
    }
    Ok(tables)
}

fn check_rows<'a, T>(
    table: &'static str,
    facts: &TableFacts,
    project: &str,
    max_row_bytes: usize,
    mut read: impl FnMut() -> io::Result<Option<Row<'a, T>>>,
    mut visit: impl FnMut(T) -> Result<(), Refusal>,
) -> Result<(), Refusal> {
    let mut count = 0u64;
    let mut digest = Sha256::new();
    while let Some(row) = read().map_err(read_error(table))? {
        count = count.checked_add(1).ok_or(Refusal::Excess(table))?;
        if count > facts.count {
            return Err(Refusal::Excess(table));
        }
        if row.project != project {
            return Err(Refusal::RowProject(table));
        }
        if row.bytes.len() > max_row_bytes {
            return Err(Refusal::Limit(table));
        }
        digest.update(row.bytes);
        visit(row.value)?;
    }
    if count != facts.count {
        return Err(Refusal::Short(table));
    }
    if BlobHash::from_digest(digest.finalize().into()) != facts.digest {
        return Err(Refusal::SyntheticDigest(table));
    }
    Ok(())
}

fn check_blob<'a>(
    entry: BlobEntry,
    read: &mut impl FnMut() -> io::Result<Option<Chunk<'a>>>,
) -> Result<(), Refusal> {
    let mut validator = BlobChunks::new(entry.hash, entry.length);
    for _ in 0..entry.length.max(1).div_ceil(CHUNK_BYTES) {
        let chunk = read()
            .map_err(read_error(CHUNKS))?
            .ok_or(ChunkTransferError::Blob(InvalidExportBlob::Incomplete))?;
        if chunk.hash != entry.hash {
            return Err(ChunkTransferError::UnexpectedHash.into());
        }
        validator = validator
            .push(chunk.number, chunk.bytes)
            .map_err(ChunkTransferError::from)?;
    }
    validator.finish().map_err(ChunkTransferError::from)?;
    Ok(())
}

fn read_error(table: &'static str) -> impl FnOnce(io::Error) -> Refusal {
    move |source| Refusal::Read { table, source }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    const PROJECT: &str = "synthetic-project";
    const FOREIGN: &str = "other-synthetic-project";
    const TASK_ROW: &[u8] = b"task-one\n";
    const MULTI_ROW: &[u8] = b"multi-blob\n";
    const EMPTY_ROW: &[u8] = b"empty-blob\n";
    const EMPTY_DIGEST: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const POLICY: Policy = Policy {
        format: 1,
        schema: 7,
        tables: &["tasks", "agents"],
        max_rows_per_table: 32,
        max_row_bytes: 64,
        max_blob_bytes: 4 * CHUNK_BYTES,
    };

    struct PublicationSpy(Cell<u32>);

    impl PublicationSpy {
        fn publish(&self) {
            self.0.set(self.0.get() + 1);
        }

        // Test-only publisher seam. A result can get here on clean counts,
        // but only independently verified evidence could release publication.
        fn after_check(
            &self,
            result: Result<CountsAndCompleteness, Refusal>,
        ) -> Result<DigestState, Refusal> {
            let CountsAndCompleteness { digest_state } = result?;
            let verified = match digest_state {
                DigestState::NotVerified => false,
            };
            self.release_if_verified(verified);
            Ok(digest_state)
        }

        fn release_if_verified(&self, verified: bool) {
            if verified {
                self.publish();
            }
        }
    }

    fn row<T>(bytes: &[u8], value: T) -> Row<'_, T> {
        Row {
            project: PROJECT,
            bytes,
            value,
        }
    }

    fn entry<'a>(name: &'a str, count: u64, digest: &'a str) -> TableManifest<'a> {
        TableManifest {
            name,
            count,
            digest,
        }
    }

    fn manifest<'a>(tables: &'a [TableManifest<'a>]) -> Manifest<'a> {
        Manifest {
            project: PROJECT,
            format: POLICY.format,
            schema: POLICY.schema,
            tables,
            blob_count: 0,
            blob_bytes: 0,
        }
    }

    fn empty_tables() -> [TableManifest<'static>; 3] {
        ["tasks", "agents", BLOBS].map(|name| entry(name, 0, EMPTY_DIGEST))
    }

    fn assert_refused(
        result: Result<CountsAndCompleteness, Refusal>,
        expected: impl FnOnce(&Refusal) -> bool,
    ) {
        let spy = PublicationSpy(Cell::new(0));
        let error = spy.after_check(result).unwrap_err();
        assert!(expected(&error), "{error:?}");
        assert_eq!(spy.0.get(), 0);
    }

    fn check_empty_inputs(manifests: &[Manifest<'_>]) -> Result<CountsAndCompleteness, Refusal> {
        check_project(
            &POLICY,
            PROJECT,
            manifests,
            |_| Ok(None),
            || Ok(None),
            || Ok(None),
        )
    }

    #[test]
    fn matching_empty_project_proves_only_counts_and_completeness() {
        let spy = PublicationSpy(Cell::new(0));
        let result = check_empty_inputs(&[manifest(&empty_tables())]);
        assert_eq!(spy.after_check(result).unwrap(), DigestState::NotVerified);
        assert_eq!(spy.0.get(), 0);
        spy.release_if_verified(true);
        assert_eq!(spy.0.get(), 1);
    }

    struct Populated {
        first: Vec<u8>,
        multi: BlobHash,
    }

    impl Populated {
        fn new() -> Self {
            let first = vec![b'x'; CHUNK_BYTES as usize];
            let multi = BlobHash::of(&[first.as_slice(), b"y"].concat());
            assert!(multi.as_bytes() < BlobHash::of(b"").as_bytes());
            Self { first, multi }
        }

        fn inventory(&self) -> [Row<'static, BlobEntry>; 2] {
            [
                row(
                    MULTI_ROW,
                    BlobEntry {
                        hash: self.multi,
                        length: CHUNK_BYTES + 1,
                    },
                ),
                row(
                    EMPTY_ROW,
                    BlobEntry {
                        hash: BlobHash::of(b""),
                        length: 0,
                    },
                ),
            ]
        }

        fn chunks(&self) -> [Chunk<'_>; 3] {
            [
                Chunk {
                    hash: self.multi,
                    number: 0,
                    bytes: &self.first,
                },
                Chunk {
                    hash: self.multi,
                    number: 1,
                    bytes: b"y",
                },
                Chunk {
                    hash: BlobHash::of(b""),
                    number: 0,
                    bytes: b"",
                },
            ]
        }

        fn run<'a>(
            &self,
            blob_bytes: u64,
            read_blob: impl FnMut() -> io::Result<Option<Row<'a, BlobEntry>>>,
            read_chunk: impl FnMut() -> io::Result<Option<Chunk<'a>>>,
        ) -> Result<CountsAndCompleteness, Refusal> {
            let task_digest = BlobHash::of(TASK_ROW).to_string();
            let blob_digest = BlobHash::of(&[MULTI_ROW, EMPTY_ROW].concat()).to_string();
            let tables = [
                entry(BLOBS, 2, &blob_digest),
                entry("agents", 0, EMPTY_DIGEST),
                entry("tasks", 1, &task_digest),
            ];
            let mut tasks = [row(TASK_ROW, ())].into_iter();
            check_project(
                &POLICY,
                PROJECT,
                &[Manifest {
                    blob_count: 2,
                    blob_bytes,
                    ..manifest(&tables)
                }],
                |table| Ok((table == "tasks").then(|| tasks.next()).flatten()),
                read_blob,
                read_chunk,
            )
        }
    }

    #[test]
    fn matching_populated_project_with_empty_and_multichunk_blobs_keeps_digest_unverified() {
        let fixture = Populated::new();
        let mut blobs = fixture.inventory().into_iter();
        let mut chunks = fixture.chunks().into_iter();
        let spy = PublicationSpy(Cell::new(0));
        let result = fixture.run(CHUNK_BYTES + 1, || Ok(blobs.next()), || Ok(chunks.next()));
        assert_eq!(spy.after_check(result).unwrap(), DigestState::NotVerified);
        assert_eq!(spy.0.get(), 0);
    }

    #[test]
    fn refuses_wrong_manifest_project_versions_and_cardinality_before_reads() {
        let tables = empty_tables();
        let check = |manifests: &[Manifest<'_>]| {
            check_project(
                &POLICY,
                PROJECT,
                manifests,
                |_| panic!("row read"),
                || panic!("blob read"),
                || panic!("chunk read"),
            )
        };
        assert_refused(check(&[]), |e| matches!(e, Refusal::ManifestCount));
        assert_refused(check(&[manifest(&tables), manifest(&tables)]), |e| {
            matches!(e, Refusal::ManifestCount)
        });
        assert_refused(
            check(&[Manifest {
                project: FOREIGN,
                ..manifest(&tables)
            }]),
            |e| matches!(e, Refusal::ManifestProject),
        );
        for (format, schema) in [(2, POLICY.schema), (POLICY.format, 8)] {
            assert_refused(
                check(&[Manifest {
                    format,
                    schema,
                    ..manifest(&tables)
                }]),
                |e| matches!(e, Refusal::Version),
            );
        }
    }

    #[test]
    fn refuses_missing_duplicate_extra_and_private_entries_before_reads() {
        let check = |tables: &[TableManifest<'_>]| {
            check_project(
                &POLICY,
                PROJECT,
                &[manifest(tables)],
                |_| panic!("row read"),
                || panic!("blob read"),
                || panic!("chunk read"),
            )
        };
        let [task, agent, blob] = empty_tables();
        assert_refused(check(&[task, blob]), |e| {
            matches!(e, Refusal::MissingTable("agents"))
        });
        let [task, _, blob] = empty_tables();
        assert_refused(
            check(&[task, agent, blob, entry("agents", 0, EMPTY_DIGEST)]),
            |e| matches!(e, Refusal::DuplicateTable("agents")),
        );
        for name in [
            "extra",
            "leases",
            "intents",
            "request_keys",
            "maintenance_jobs",
            "identities",
            "authority_markers",
        ] {
            let [task, agent, blob] = empty_tables();
            assert_refused(
                check(&[task, agent, blob, entry(name, 0, EMPTY_DIGEST)]),
                |e| matches!(e, Refusal::UnexpectedTable),
            );
        }
    }

    #[test]
    fn refuses_unbounded_manifest_values_bad_digest_and_disagreeing_blob_count() {
        let check = |manifest: Manifest<'_>| {
            check_project(
                &POLICY,
                PROJECT,
                &[manifest],
                |_| panic!("row read"),
                || panic!("blob read"),
                || panic!("chunk read"),
            )
        };
        let mut tables = empty_tables();
        tables[0].count = POLICY.max_rows_per_table + 1;
        assert_refused(check(manifest(&tables)), |e| {
            matches!(e, Refusal::Limit("tasks"))
        });
        tables[0].count = 0;
        tables[0].digest = "not-a-digest";
        assert_refused(check(manifest(&tables)), |e| {
            matches!(e, Refusal::DigestSyntax("tasks"))
        });
        let tables = empty_tables();
        assert_refused(
            check(Manifest {
                blob_count: 1,
                ..manifest(&tables)
            }),
            |e| matches!(e, Refusal::BlobCount),
        );
        assert_refused(
            check(Manifest {
                blob_bytes: POLICY.max_blob_bytes + 1,
                ..manifest(&tables)
            }),
            |e| matches!(e, Refusal::Limit(BLOBS)),
        );
    }

    fn one_task<'a>(
        mut read: impl FnMut() -> io::Result<Option<Row<'a, ()>>>,
    ) -> Result<CountsAndCompleteness, Refusal> {
        let digest = BlobHash::of(TASK_ROW).to_string();
        let [_, agent, blob] = empty_tables();
        check_project(
            &POLICY,
            PROJECT,
            &[manifest(&[entry("tasks", 1, &digest), agent, blob])],
            |table| if table == "tasks" { read() } else { Ok(None) },
            || Ok(None),
            || Ok(None),
        )
    }

    #[test]
    fn truncation_and_a_read_error_at_the_expected_end_refuse_before_publication() {
        assert_refused(one_task(|| Ok(None)), |e| {
            matches!(e, Refusal::Short("tasks"))
        });
        let mut first = Some(row(TASK_ROW, ()));
        assert_refused(
            one_task(|| {
                first
                    .take()
                    .map(Some)
                    .ok_or(io::ErrorKind::UnexpectedEof.into())
            }),
            |e| {
                matches!(e, Refusal::Read { table: "tasks", source }
                if source.kind() == io::ErrorKind::UnexpectedEof)
            },
        );
    }

    #[test]
    fn refuses_first_excess_row_without_another_read() {
        let mut reads = 0;
        assert_refused(
            one_task(|| {
                reads += 1;
                assert!(reads <= 2, "read again after the first excess row");
                Ok(Some(row(TASK_ROW, ())))
            }),
            |e| matches!(e, Refusal::Excess("tasks")),
        );
        assert_eq!(reads, 2);
    }

    #[test]
    fn refuses_a_foreign_row_a_large_row_and_changed_bytes_at_equal_count() {
        let mut foreign = Some(Row {
            project: FOREIGN,
            ..row(TASK_ROW, ())
        });
        assert_refused(one_task(|| Ok(foreign.take())), |e| {
            matches!(e, Refusal::RowProject("tasks"))
        });
        let mut large = Some(row(&[0; POLICY.max_row_bytes + 1], ()));
        assert_refused(one_task(|| Ok(large.take())), |e| {
            matches!(e, Refusal::Limit("tasks"))
        });
        let mut changed = Some(row(b"task-two\n", ()));
        assert_refused(one_task(|| Ok(changed.take())), |e| {
            matches!(e, Refusal::SyntheticDigest("tasks"))
        });
    }

    #[test]
    fn refuses_orphan_missing_and_misidentified_chunks() {
        let fixture = Populated::new();
        let mut blobs = fixture.inventory().into_iter();
        let mut chunks = fixture.chunks().into_iter().chain([Chunk {
            hash: BlobHash::of(b"orphan"),
            number: 0,
            bytes: b"orphan",
        }]);
        assert_refused(
            fixture.run(CHUNK_BYTES + 1, || Ok(blobs.next()), || Ok(chunks.next())),
            |e| matches!(e, Refusal::Blob(ChunkTransferError::ExtraRows)),
        );
        let mut blobs = fixture.inventory().into_iter();
        let mut chunks = fixture.chunks().into_iter().take(2);
        assert_refused(
            fixture.run(CHUNK_BYTES + 1, || Ok(blobs.next()), || Ok(chunks.next())),
            |e| {
                matches!(
                    e,
                    Refusal::Blob(ChunkTransferError::Blob(InvalidExportBlob::Incomplete))
                )
            },
        );
        let mut blobs = fixture.inventory().into_iter();
        let mut chunks = fixture.chunks().into_iter().skip(2);
        assert_refused(
            fixture.run(CHUNK_BYTES + 1, || Ok(blobs.next()), || Ok(chunks.next())),
            |e| matches!(e, Refusal::Blob(ChunkTransferError::UnexpectedHash)),
        );
    }

    #[test]
    fn a_clean_inventory_end_before_the_last_declared_blob_refuses_without_publication() {
        let fixture = Populated::new();
        // The whole final inventory row and its chunk are absent. Both streams
        // end cleanly and every delivered blob is complete.
        let mut blobs = fixture.inventory().into_iter().take(1);
        let mut chunks = fixture.chunks().into_iter().take(2);
        // The declared byte total still matches: the omitted blob is empty, so
        // only the declared row count can expose the loss.
        assert_refused(
            fixture.run(CHUNK_BYTES + 1, || Ok(blobs.next()), || Ok(chunks.next())),
            |e| matches!(e, Refusal::Short(BLOBS)),
        );
    }

    #[test]
    fn refuses_late_read_errors_on_the_blob_inventory_and_chunk_stream() {
        let fixture = Populated::new();
        let mut blobs = fixture.inventory().into_iter();
        let mut chunks = fixture.chunks().into_iter();
        assert_refused(
            fixture.run(
                CHUNK_BYTES + 1,
                || {
                    blobs
                        .next()
                        .map(Some)
                        .ok_or(io::ErrorKind::UnexpectedEof.into())
                },
                || Ok(chunks.next()),
            ),
            |e| matches!(e, Refusal::Read { table: BLOBS, .. }),
        );

        let mut blobs = fixture.inventory().into_iter();
        let mut chunks = fixture.chunks().into_iter();
        assert_refused(
            fixture.run(
                CHUNK_BYTES + 1,
                || Ok(blobs.next()),
                || {
                    chunks
                        .next()
                        .map(Some)
                        .ok_or(io::ErrorKind::UnexpectedEof.into())
                },
            ),
            |e| matches!(e, Refusal::Read { table: CHUNKS, .. }),
        );
    }

    #[test]
    fn refuses_blob_total_on_both_sides_and_blob_chunk_byte_mismatch() {
        let fixture = Populated::new();
        for bytes in [CHUNK_BYTES, CHUNK_BYTES + 2] {
            let mut blobs = fixture.inventory().into_iter();
            let mut chunks = fixture.chunks().into_iter();
            assert_refused(
                fixture.run(bytes, || Ok(blobs.next()), || Ok(chunks.next())),
                |e| matches!(e, Refusal::BlobBytes),
            );
        }
        for (bytes, expected) in [
            (&b""[..], InvalidExportBlob::ChunkSize),
            (&b"z"[..], InvalidExportBlob::Digest),
        ] {
            let mut blobs = fixture.inventory().into_iter();
            let mut chunks = fixture.chunks();
            chunks[1].bytes = bytes;
            let mut chunks = chunks.into_iter();
            assert_refused(
                fixture.run(CHUNK_BYTES + 1, || Ok(blobs.next()), || Ok(chunks.next())),
                |e| matches!(e, Refusal::Blob(ChunkTransferError::Blob(kind)) if *kind == expected),
            );
        }
    }

    #[test]
    fn refuses_unordered_inventory_and_overflow_before_reading_more_chunks() {
        let fixture = Populated::new();
        for (second_hash, length) in [
            (fixture.multi, 0),
            (BlobHash::from_digest([0xff; 32]), u64::MAX),
        ] {
            let [first, mut second] = fixture.inventory();
            second.value = BlobEntry {
                hash: second_hash,
                length,
            };
            let mut blobs = [first, second].into_iter();
            let mut chunks = fixture.chunks().into_iter().take(2);
            assert_refused(
                fixture.run(
                    CHUNK_BYTES + 1,
                    || Ok(blobs.next()),
                    || {
                        Ok(Some(
                            chunks.next().expect("refuse before another chunk read"),
                        ))
                    },
                ),
                |e| {
                    if length == 0 {
                        matches!(e, Refusal::Blob(ChunkTransferError::InventoryOrder))
                    } else {
                        matches!(e, Refusal::BlobOverflow)
                    }
                },
            );
        }
    }
}
