//! The v1 chunk projection. The caller supplies a single project's blob
//! inventory and a connection whose schema and read limits it has checked.

use std::fs::Permissions;
use std::io::{self, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use rusqlite::{Connection, params, types::ValueRef};
use tempfile::{Builder, TempDir};

use crate::blob::BlobHash;
use crate::data_dir::confined::{ConfinedDir, ConfinedError};
use crate::import::export_chunks::{BlobChunks, CHUNK_BYTES, InvalidExportBlob};

#[derive(Clone, Copy)]
pub(super) struct BlobEntry {
    pub(super) hash: BlobHash,
    pub(super) length: u64,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ChunkTransferError {
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Confined(#[from] ConfinedError),
    #[error(transparent)]
    Blob(#[from] InvalidExportBlob),
    #[error("export blob inventory is not strictly in hash order")]
    InventoryOrder,
    #[error("export blob source is longer than its inventory length")]
    SourceLength,
    #[error("export blob row does not name the expected hash")]
    UnexpectedHash,
    #[error("export blob row does not hold a BLOB value")]
    ChunkType,
    #[error("export has more blob rows than its inventory")]
    ExtraRows,
}

pub(super) fn check_inventory_step(
    previous: Option<BlobHash>,
    current: BlobHash,
) -> Result<(), ChunkTransferError> {
    if previous.is_some_and(|hash| hash.as_bytes() >= current.as_bytes()) {
        return Err(ChunkTransferError::InventoryOrder);
    }
    Ok(())
}

fn check_inventory(inventory: &[BlobEntry]) -> Result<(), ChunkTransferError> {
    let mut previous = None;
    for entry in inventory {
        check_inventory_step(previous, entry.hash)?;
        previous = Some(entry.hash);
    }
    Ok(())
}

/// Stream the inventory into a fresh scratch export table. Roll back all
/// inserted rows if a source is unreadable or disagrees with its inventory.
fn write_rows<R: Read>(
    export: &mut Connection,
    inventory: &[BlobEntry],
    mut open_source: impl FnMut(BlobHash) -> io::Result<R>,
) -> Result<(), ChunkTransferError> {
    check_inventory(inventory)?;
    let transaction = export.transaction()?;
    {
        let mut insert = transaction.prepare(
            "INSERT INTO export_blob_chunks (sha256, chunk_no, bytes) VALUES (?1, ?2, ?3)",
        )?;
        let mut buffer = vec![0; CHUNK_BYTES as usize];
        for entry in inventory {
            let hash = entry.hash.to_string();
            let mut source = open_source(entry.hash)?;
            let mut validator = BlobChunks::new(entry.hash, entry.length);
            let mut remaining = entry.length;
            for number in 0..entry.length.max(1).div_ceil(CHUNK_BYTES) {
                let size = remaining.min(CHUNK_BYTES);
                let bytes = &mut buffer[..size as usize];
                source.read_exact(bytes)?;
                // Dividing any u64 byte length into 1 MiB chunks fits in i64.
                validator = validator.push(number as i64, bytes)?;
                insert.insert(params![hash, number as i64, bytes as &[u8]])?;
                remaining -= size;
            }
            validator.finish()?;
            if io::copy(&mut source.take(1), &mut io::sink())? != 0 {
                return Err(ChunkTransferError::SourceLength);
            }
        }
    }
    transaction.commit()?;
    Ok(())
}

/// Read the checked projection from an already guarded connection. The scratch
/// directory is handed back only after all rows validate. It is never installed
/// in a data directory. The caller owns the trusted parent and the input checks
/// outside this projection, including schema, manifest, and project scope.
fn read_rows(
    export: &Connection,
    inventory: &[BlobEntry],
    scratch_parent: &Path,
) -> Result<TempDir, ChunkTransferError> {
    check_inventory(inventory)?;
    // Keep the contract's plain scan. Checking the observed sequence catches
    // out-of-order rows that a sorting query would silently repair.
    let mut select =
        export.prepare("SELECT sha256, chunk_no, bytes FROM export_blob_chunks NOT INDEXED")?;
    let mut rows = select.query([])?;
    let staging = Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in(scratch_parent)?;
    let sink = ConfinedDir::open(staging.path())?;
    for entry in inventory {
        let hash = entry.hash.to_string();
        let mut output = sink.create_file(&hash)?;
        let mut validator = BlobChunks::new(entry.hash, entry.length);
        for _ in 0..entry.length.max(1).div_ceil(CHUNK_BYTES) {
            let row = rows.next()?.ok_or(InvalidExportBlob::Incomplete)?;
            if row.get_ref(0)? != ValueRef::Text(hash.as_bytes()) {
                return Err(ChunkTransferError::UnexpectedHash);
            }
            let ValueRef::Blob(bytes) = row.get_ref(2)? else {
                return Err(ChunkTransferError::ChunkType);
            };
            validator = validator.push(row.get(1)?, bytes)?;
            output.write_all(bytes)?;
        }
        validator.finish()?;
        output.sync_all()?;
    }
    if rows.next()?.is_some() {
        return Err(ChunkTransferError::ExtraRows);
    }
    sink.sync()?;
    Ok(staging)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::import::export::{HEADER_BYTES, InvalidExportHeader, check_header};
    use rusqlite::OpenFlags;
    use rusqlite::config::DbConfig;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use rusqlite::limits::Limit;
    use std::fs::{self, File};
    use std::path::PathBuf;

    const MIB: usize = 1_048_576;
    const MULTI: &str = "0f73609aa2434931a797334feee5c729500622d2a92a3964ca4400e8a037a72c";

    struct Fixture {
        root: TempDir,
        inventory: Vec<BlobEntry>,
    }

    impl Fixture {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            fs::create_dir(root.path().join("source")).unwrap();
            fs::create_dir(root.path().join("scratch")).unwrap();
            // Independently computed digests in ascending byte order.
            let inputs = [
                (
                    MULTI,
                    [vec![0x12; MIB], vec![0xf3; MIB], b"tail".to_vec()].concat(),
                ),
                (
                    "16c7f1d8a38b4b84560e558ab03b13c82e2ff374d87eaacb4df22f03604e7a4f",
                    vec![0xa5; MIB],
                ),
                (
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                    Vec::new(),
                ),
            ];
            let inventory = inputs
                .into_iter()
                .map(|(hex, bytes)| {
                    let hash = hex.parse().unwrap();
                    fs::write(root.path().join("source").join(hex), &bytes).unwrap();
                    BlobEntry {
                        hash,
                        length: bytes.len() as u64,
                    }
                })
                .collect();
            Self { root, inventory }
        }

        fn source(&self, hash: BlobHash) -> PathBuf {
            self.root.path().join("source").join(hash.to_string())
        }

        fn scratch(&self) -> PathBuf {
            self.root.path().join("scratch")
        }

        fn export_path(&self) -> PathBuf {
            self.root.path().join("projection.sqlite")
        }

        fn new_projection(&self) -> Connection {
            let conn = Connection::open(self.export_path()).unwrap();
            // Trusted fixture DDL for the three-column projection only.
            conn.execute_batch(
                "PRAGMA page_size = 4096;
                 PRAGMA journal_mode = DELETE;
                 PRAGMA user_version = 1;
                 PRAGMA application_id = 1330791256;
                 CREATE TABLE export_blob_chunks (sha256 TEXT, chunk_no INTEGER, bytes BLOB);",
            )
            .unwrap();
            conn
        }

        fn write(&self, conn: &mut Connection) -> Result<(), ChunkTransferError> {
            write_rows(conn, &self.inventory, |hash| File::open(self.source(hash)))
        }

        fn assert_scratch_empty(&self) {
            assert!(fs::read_dir(self.scratch()).unwrap().next().is_none());
        }
    }

    fn fixture_header(path: &Path) -> Result<(), InvalidExportHeader> {
        let mut file = File::open(path).unwrap();
        let mut prefix = [0; HEADER_BYTES];
        if let Err(error) = file.read_exact(&mut prefix) {
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
            return Err(InvalidExportHeader);
        }
        check_header(&prefix, file.metadata().unwrap().len())
    }

    #[derive(Debug, thiserror::Error)]
    enum FixtureError {
        #[error(transparent)]
        Header(#[from] InvalidExportHeader),
        #[error(transparent)]
        Sql(#[from] rusqlite::Error),
        #[error("fixture integrity check failed")]
        Integrity,
    }

    fn open_trusted_projection(path: &Path) -> Result<Connection, FixtureError> {
        fixture_header(path)?;
        // Only called with generated paths to our own projection fixtures.
        let uri = format!("file:{}?mode=ro&immutable=1", path.display());
        let mut conn = Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
        )?;
        for (setting, enabled) in [
            (DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true),
            (DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false),
            (DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, false),
            (DbConfig::SQLITE_DBCONFIG_ENABLE_VIEW, false),
        ] {
            conn.set_db_config(setting, enabled)?;
        }
        conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 2_097_152)?;
        conn.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
        conn.set_limit(Limit::SQLITE_LIMIT_SCHEMA, 128)?;
        conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Select
            | AuthAction::Pragma {
                pragma_name: "quick_check" | "mmap_size" | "cell_size_check" | "cache_size",
                ..
            }
            | AuthAction::Read {
                table_name: "export_blob_chunks",
                column_name: "sha256" | "chunk_no" | "bytes",
            } => Authorization::Allow,
            _ => Authorization::Deny,
        }))?;
        conn.execute_batch(
            "PRAGMA mmap_size = 0; PRAGMA cell_size_check = ON; PRAGMA cache_size = -8192;",
        )?;
        let integrity: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
        if integrity != "ok" {
            return Err(FixtureError::Integrity);
        }
        Ok(conn)
    }

    #[test]
    fn writes_and_reads_empty_exact_and_multiple_chunks() {
        let fixture = Fixture::new();
        let mut export = fixture.new_projection();
        fixture.write(&mut export).unwrap();

        let stats: (i64, i64, i64) = export
            .query_row(
                "SELECT count(DISTINCT sha256), count(*), sum(length(bytes)) FROM export_blob_chunks",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(stats, (3, 5, 3_145_732));
        let geometry = export
            .prepare("SELECT chunk_no, length(bytes) FROM export_blob_chunks ORDER BY rowid")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, u32>(1)? as usize))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(geometry, [(0, MIB), (1, MIB), (2, 4), (0, MIB), (0, 0)]);
        drop(export);

        let export = open_trusted_projection(&fixture.export_path()).unwrap();
        let staged = read_rows(&export, &fixture.inventory, &fixture.scratch()).unwrap();
        assert_eq!(fs::read_dir(staged.path()).unwrap().count(), 3);
        for entry in &fixture.inventory {
            let source = fs::read(fixture.source(entry.hash)).unwrap();
            let dest = fs::read(staged.path().join(entry.hash.to_string())).unwrap();
            assert_eq!(source.len() as u64, entry.length);
            assert_eq!(dest.len() as u64, entry.length);
            assert_eq!(source, dest);
            assert_eq!(BlobHash::of(&source), entry.hash);
            assert_eq!(BlobHash::of(&dest), entry.hash);
        }
        drop(staged);
        fixture.assert_scratch_empty();
    }

    #[test]
    fn refuses_damaged_rows_and_discards_all_staging() {
        use ChunkTransferError as Error;
        type DamageCase = (&'static str, fn(&Error) -> bool);
        let cases: &[DamageCase] = &[
            ("DELETE FROM export_blob_chunks WHERE rowid = 2", |e| {
                matches!(e, Error::Blob(InvalidExportBlob::ChunkNumber))
            }),
            ("DELETE FROM export_blob_chunks WHERE rowid = 5", |e| {
                matches!(e, Error::Blob(InvalidExportBlob::Incomplete))
            }),
            (
                "UPDATE export_blob_chunks SET rowid = -rowid - 1 WHERE rowid IN (2, 3)",
                |e| matches!(e, Error::Blob(InvalidExportBlob::ChunkNumber)),
            ),
            (
                "UPDATE export_blob_chunks SET bytes = zeroblob(1048576) WHERE rowid = 4",
                |e| matches!(e, Error::Blob(InvalidExportBlob::Digest)),
            ),
            (
                "UPDATE export_blob_chunks SET bytes = X'746169' WHERE rowid = 3",
                |e| matches!(e, Error::Blob(InvalidExportBlob::ChunkSize)),
            ),
            (
                "UPDATE export_blob_chunks SET bytes = '' WHERE rowid = 5",
                |e| matches!(e, Error::ChunkType),
            ),
            (
                "UPDATE export_blob_chunks SET sha256 = '../outside' WHERE rowid = 5",
                |e| matches!(e, Error::UnexpectedHash),
            ),
            (
                "INSERT INTO export_blob_chunks SELECT sha256, chunk_no, bytes FROM export_blob_chunks WHERE rowid = 5",
                |e| matches!(e, Error::ExtraRows),
            ),
        ];
        for (damage, expected) in cases {
            let fixture = Fixture::new();
            let mut export = fixture.new_projection();
            fixture.write(&mut export).unwrap();
            export.execute(damage, []).unwrap();
            drop(export);
            let export = open_trusted_projection(&fixture.export_path()).unwrap();
            let Err(error) = read_rows(&export, &fixture.inventory, &fixture.scratch()) else {
                panic!("{damage}: the damaged projection was accepted");
            };
            assert!(expected(&error), "{damage}: {error:?}");
            fixture.assert_scratch_empty();
        }
    }

    #[test]
    fn refuses_non_page_truncation_at_header_and_whole_page_truncation_at_integrity() {
        let fixture = Fixture::new();
        let mut export = fixture.new_projection();
        fixture.write(&mut export).unwrap();
        drop(export);
        let path = fixture.export_path();
        let file = File::options().write(true).open(&path).unwrap();
        let length = file.metadata().unwrap().len();
        file.set_len(length - 1).unwrap();
        assert!(matches!(
            open_trusted_projection(&path),
            Err(FixtureError::Header(_))
        ));
        file.set_len(length - 4096).unwrap();
        assert_eq!(fixture_header(&path), Ok(()));
        assert!(matches!(
            open_trusted_projection(&path),
            Err(FixtureError::Integrity | FixtureError::Sql(_))
        ));
        file.set_len(99).unwrap();
        assert!(matches!(
            open_trusted_projection(&path),
            Err(FixtureError::Header(_))
        ));
        fixture.assert_scratch_empty();
    }

    #[test]
    fn changed_source_rolls_back_even_after_prior_blobs_were_written() {
        let fixture = Fixture::new();
        let mut export = fixture.new_projection();
        let last = fixture.source(fixture.inventory.last().unwrap().hash);
        fs::write(last, b"x").unwrap();
        assert!(matches!(
            fixture.write(&mut export),
            Err(ChunkTransferError::SourceLength)
        ));
        let count: i64 = export
            .query_row("SELECT count(*) FROM export_blob_chunks", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn refuses_an_inventory_out_of_hash_order_on_both_sides() {
        let fixture = Fixture::new();
        let mut unordered = fixture.inventory.clone();
        unordered.swap(0, 1);
        // The writer refuses before any row is inserted.
        let mut export = fixture.new_projection();
        assert!(matches!(
            write_rows(&mut export, &unordered, |hash| File::open(
                fixture.source(hash)
            )),
            Err(ChunkTransferError::InventoryOrder)
        ));
        let count: i64 = export
            .query_row("SELECT count(*) FROM export_blob_chunks", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
        drop(export);
        // The reader refuses before any row is read.
        let export = open_trusted_projection(&fixture.export_path()).unwrap();
        assert!(matches!(
            read_rows(&export, &unordered, &fixture.scratch()),
            Err(ChunkTransferError::InventoryOrder)
        ));
        fixture.assert_scratch_empty();
    }

    #[test]
    fn a_source_shorter_than_its_inventory_length_rolls_back_all_rows() {
        let fixture = Fixture::new();
        // The second blob, so that the first one's rows are already inserted.
        let short = fixture.source(fixture.inventory[1].hash);
        let file = File::options().write(true).open(short).unwrap();
        file.set_len(MIB as u64 - 1).unwrap();
        let mut export = fixture.new_projection();
        assert!(matches!(
            fixture.write(&mut export),
            Err(ChunkTransferError::Io(ref error)) if error.kind() == io::ErrorKind::UnexpectedEof
        ));
        let count: i64 = export
            .query_row("SELECT count(*) FROM export_blob_chunks", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
}
