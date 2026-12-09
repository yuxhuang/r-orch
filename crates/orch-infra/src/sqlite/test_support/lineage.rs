//! Offline synthetic database controls; no SQL or path input escapes this module.
use super::*;
use crate::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_core::store::{Caller, leases::Lease};
use rusqlite::{Connection, backup::Backup, params, types::Value};
use std::collections::BTreeMap;

/// Every table and row, including daemon-wide rows and empty tables. Debug
/// values preserve SQLite storage classes; rows are sorted for exact comparisons.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseRows {
    pub(super) tables: BTreeMap<String, Vec<String>>,
}

impl DatabaseRows {
    /// Inspect the complete, deterministically ordered table snapshots.
    pub fn tables(&self) -> &BTreeMap<String, Vec<String>> {
        &self.tables
    }
}

/// A real SQLite backup held in memory, bound to the directory that produced it.
/// Blob files and spool records are deliberately outside this database image.
pub struct DatabaseImage {
    data: Arc<DataDir>,
    connection: Connection,
}

/// A closed synthetic storage instance retaining its exclusive directory guard.
/// Synchronous methods perform blocking I/O: call them on a blocking thread.
/// This fixture is not the product backup/restore command or its R100/R138 proof.
pub struct OfflineDatabase {
    data: Arc<DataDir>,
}
impl OfflineDatabase {
    /// Stop admission, settle admitted work and join workers before offline I/O.
    /// Other storage clones become closed too. Drop live read snapshots first.
    pub async fn close(storage: SqliteStorage) -> Result<Self> {
        let data = storage.synthetic_data()?;
        storage.close().await?;
        Ok(Self { data })
    }

    /// Read the current restore lineage while no storage workers are running.
    pub fn lineage(&self) -> Result<String> {
        let conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)?;
        Ok(conn.query_row(
            "SELECT value FROM daemon_config WHERE key='lineage'",
            [],
            |r| r.get(0),
        )?)
    }

    /// Change only an exact current lease's stored lineage. The caller's finish
    /// token, claim epoch and daemon lineage stay current, producing row 6 rather
    /// than row 4. Refuse a stale or differently scoped selection without writes.
    pub fn foreign_lease(&mut self, caller: &Caller, expected: &Lease) -> Result<()> {
        let mut conn = open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal)?;
        let tx = conn.transaction()?;
        if crate::sqlite::leases::lineage(&tx)? != expected.lineage
            || crate::sqlite::leases::get_lease(&tx, caller, &expected.task)
                .map_err(SqliteError::from)?
                .as_ref()
                != Some(expected)
        {
            return Err(SqliteError::Unrepresentable(
                "synthetic lease is not current".into(),
            ));
        }
        let epoch = i64::try_from(expected.epoch)
            .map_err(|_| SqliteError::Unrepresentable("synthetic epoch overflows SQLite".into()))?;
        let changed = tx.execute(
            "UPDATE leases SET lineage=?1 WHERE project_id=?2 AND task_id=?3 AND run_id=?4 AND agent_id=?5 AND epoch=?6 AND lineage=?7",
            params![format!("synthetic-foreign-{}", expected.lineage), caller.project, expected.task, expected.run, expected.agent, epoch, expected.lineage],
        )?;
        if changed != 1 {
            return Err(SqliteError::Unrepresentable(
                "synthetic lease selection changed".into(),
            ));
        }
        tx.commit()?;
        Ok(())
    }

    /// Capture a consistent SQLite image, including any checkpointed WAL data.
    pub fn backup(&self) -> Result<DatabaseImage> {
        let source = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)?;
        let mut connection = Connection::open_in_memory()?;
        Backup::new(&source, &mut connection)?.run_to_completion(
            128,
            std::time::Duration::ZERO,
            None,
        )?;
        Ok(DatabaseImage {
            data: self.data.clone(),
            connection,
        })
    }

    /// Restore actual SQLite pages, then give the restored state a new 128-bit
    /// lineage and end restored leases. Reopen separately before a consumer runs.
    /// Spool retention/retirement is the consumer's decision and is untouched.
    pub fn restore(&mut self, image: DatabaseImage) -> Result<()> {
        if !Arc::ptr_eq(&self.data, &image.data) {
            return Err(SqliteError::Unrepresentable(
                "synthetic image belongs to another instance".into(),
            ));
        }
        let mut target = open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal)?;
        Backup::new(&image.connection, target.for_migration())?.run_to_completion(
            128,
            std::time::Duration::ZERO,
            None,
        )?;
        let tx = target.transaction()?;
        tx.execute(
            "UPDATE daemon_config SET value=lower(hex(randomblob(16))) WHERE key='lineage'",
            [],
        )?;
        tx.execute("DELETE FROM leases", [])?;
        tx.commit()?;
        Ok(())
    }

    /// Reopen with a fresh cursor generation and an initially unarmed control.
    /// Ordinary restarts preserve the database's restore lineage.
    pub fn reopen(self, mut options: StorageOptions) -> Result<(SqliteStorage, CommitControl)> {
        options.generation = nanoid::nanoid!();
        open(self.data, options)
    }

    /// Read every row of every table through a single read transaction.
    pub fn rows(&self) -> Result<DatabaseRows> {
        let mut conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)?;
        let tx = conn.transaction()?;
        let names = tx
            .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut tables = BTreeMap::new();
        for name in names {
            let mut stmt =
                tx.prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))?;
            let n = stmt.column_count();
            let mut rows = stmt
                .query_map([], |row| {
                    Ok(format!(
                        "{:?}",
                        (0..n)
                            .map(|i| row.get::<_, Value>(i))
                            .collect::<rusqlite::Result<Vec<_>>>()?
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.sort();
            tables.insert(name, rows);
        }
        Ok(DatabaseRows { tables })
    }
}
