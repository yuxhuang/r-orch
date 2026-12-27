use super::{Result, SqliteError, SqliteMemory};
use crate::data_dir::DataDir;
use crate::data_dir::confined::{ConfinedError, FileAccess};
use crate::import::memory::{Mechanism, Reservation};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, config::DbConfig};
use std::ops::Deref;

pub(super) mod verify;

/// Open a private CHECK-capable connection to an already managed WAL database.
/// The caller's borrowed keeper stays open until the returned handle closes.
/// A borrowed directory alone cannot provide this SQLite lifetime.
pub(super) fn open_live_integrity_source<'keeper>(
    data: &DataDir,
    keeper: &'keeper ConnectionHandle<'_>,
) -> Result<LiveIntegritySource<'keeper>> {
    keeper.ensure_directory(data)?;
    if keeper.is_readonly(rusqlite::MAIN_DB)? {
        return Err(SqliteError::Backup(
            "live integrity source requires a writable WAL keeper".into(),
        ));
    }
    // Dropped with this call: it outlasts the source's own open.
    let _preflight = require_managed_wal(data)?;
    let source = crate::import::completion::open_integrity_reader(&data.database_path())?;
    check(&source, "query_only", 1)?;
    if source.is_readonly(rusqlite::MAIN_DB)? {
        return Err(SqliteError::Backup(
            "live integrity source requires CHECK support".into(),
        ));
    }
    Ok(LiveIntegritySource {
        source,
        _keeper: keeper,
    })
}

/// Open the writable connection that keeps an already managed database's WAL
/// while a tool source of it is open and closing. It opens only what is there,
/// converts and writes nothing, and is told before its first statement never
/// to checkpoint at its close, also where it is the last connection to close.
/// `proceed` is given each step before it starts, and its error ends the setup.
pub(super) fn open_live_keeper<'a>(
    data: &'a DataDir,
    memory: &SqliteMemory,
    proceed: &dyn Fn(&'static str) -> std::io::Result<()>,
) -> Result<ConnectionHandle<'a>> {
    // Held until the keeper is attached: while it is open, no close of a
    // writable connection is the database's last, also where the writer goes.
    let preflight = require_managed_wal(data)?;
    proceed("opening the keeper")?;
    let keeper = open_handle(data, FileAccess::Modify, memory, || {
        let flags = OpenFlags::SQLITE_OPEN_NOFOLLOW | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut conn = Connection::open_with_flags(
            data.database_path(),
            flags | OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        crate::import::work::trace(&mut conn)?;
        if memory.is_offline() {
            super::heap::HeapPolicy::early_connection(&conn)?;
        }
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        proceed("attaching the keeper to the log")?;
        conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
        Ok(conn)
    })?;
    drop(preflight);
    Ok(keeper)
}

/// Refuse unless the database and both WAL files are there and say WAL, asked
/// through a connection that cannot change them.
fn require_managed_wal(data: &DataDir) -> Result<Connection> {
    for name in ["orch.db", "orch.db-wal", "orch.db-shm"] {
        data.root().check_file(name, FileAccess::Modify)?;
    }
    let flags = OpenFlags::SQLITE_OPEN_NOFOLLOW | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let preflight = Connection::open_with_flags(
        data.database_path(),
        flags | OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    preflight.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
    let journal: String = preflight.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if journal != "wal" {
        return Err(SqliteError::Setting {
            name: "journal_mode",
            expected: "wal".into(),
            actual: journal,
        });
    }
    Ok(preflight)
}

/// Field order closes the tool connection while the keeper is still borrowed.
pub(super) struct LiveIntegritySource<'keeper> {
    source: Connection,
    _keeper: &'keeper ConnectionHandle<'keeper>,
}

impl LiveIntegritySource<'_> {
    pub(super) fn pin(&mut self) -> Result<rusqlite::Transaction<'_>> {
        let snapshot = self
            .source
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        snapshot.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
        Ok(snapshot)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionRole {
    Writer,
    Checkpoint,
    Reader,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Synchronous {
    #[default]
    Normal,
    Full,
}

/// A live connection cannot outlive its data directory's exclusive guard.
/// The raw connection cannot be extracted through a mutable reference:
///
/// ```compile_fail
/// use orch_infra::sqlite::ConnectionHandle;
/// fn escape(mut handle: ConnectionHandle<'_>) -> rusqlite::Connection {
///     std::mem::replace(&mut *handle, rusqlite::Connection::open_in_memory().unwrap())
/// }
/// ```
pub struct ConnectionHandle<'a> {
    connection: Connection,
    directory: &'a DataDir,
    _heap: Option<super::heap::HeapPolicy>,
    memory: SqliteMemory,
    _cache: Reservation,
    _reservation: Reservation,
}
impl Deref for ConnectionHandle<'_> {
    type Target = Connection;
    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}
impl ConnectionHandle<'_> {
    // Identity is stronger than path equality: only the guard that opened this
    // connection may own its migration copies and disk-space decision.
    pub(super) fn ensure_directory(&self, data: &DataDir) -> Result<()> {
        if !std::ptr::eq(self.directory, data) {
            return Err(SqliteError::Migration(
                "connection belongs to a different data directory".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn memory(&self) -> &SqliteMemory {
        &self.memory
    }
    fn physical_wal(&self) -> Result<u64> {
        use nix::{fcntl::AtFlags, sys::stat::fstatat};
        match fstatat(
            self.directory.root(),
            "orch.db-wal",
            AtFlags::AT_SYMLINK_NOFOLLOW,
        ) {
            Ok(stat) => u64::try_from(stat.st_size)
                .map_err(|_| self.memory.budget().overflow(Mechanism::Log).into()),
            Err(nix::errno::Errno::ENOENT) => Ok(0),
            Err(e) => Err(std::io::Error::from(e).into()),
        }
    }
    pub(super) fn admit_growth(&self) -> Result<()> {
        if !self.memory.is_offline() {
            return Ok(());
        }
        self.memory.admit(self.directory.root())?;
        super::growth::admit(
            &self.connection,
            || self.physical_wal(),
            super::growth::ALLOWANCE,
        )
    }
    pub(super) fn admit_commit_growth(&self) -> Result<()> {
        if !self.memory.is_offline() {
            return Ok(());
        }
        self.memory.admit(self.directory.root())?;
        super::growth::admit_commit(
            &self.connection,
            || self.physical_wal(),
            super::growth::ALLOWANCE,
        )
    }

    /// The transaction's borrow keeps this handle and its directory lock alive.
    pub fn transaction(&mut self) -> rusqlite::Result<rusqlite::Transaction<'_>> {
        self.connection.transaction()
    }

    // Never expose mutable access publicly: mem::replace could extract the
    // connection and let it outlive the directory guard.
    pub(super) fn for_migration(&mut self) -> &mut Connection {
        &mut self.connection
    }
}

pub fn open_connection(
    data: &DataDir,
    role: ConnectionRole,
    sync: Synchronous,
) -> Result<ConnectionHandle<'_>> {
    let memory = SqliteMemory::compatibility()?;
    open_connection_with_memory(data, role, sync, &memory)
}

/// All connections participating in an offline invocation share this context.
pub fn open_connection_with_memory<'a>(
    data: &'a DataDir,
    role: ConnectionRole,
    sync: Synchronous,
    memory: &SqliteMemory,
) -> Result<ConnectionHandle<'a>> {
    let access = if role == ConnectionRole::Reader {
        FileAccess::Read
    } else {
        FileAccess::Modify
    };
    open_handle(data, access, memory, || {
        if role != ConnectionRole::Reader {
            match data.root().create_file("orch.db") {
                Ok(_) => (),
                Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => return Err(e.into()),
            }
        }
        let flags = if role == ConnectionRole::Reader {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        };
        let mut conn = Connection::open_with_flags(
            data.database_path(),
            flags | OpenFlags::SQLITE_OPEN_NO_MUTEX | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        crate::import::work::trace(&mut conn)?;
        if memory.is_offline() {
            super::heap::HeapPolicy::early_connection(&conn)?;
        }
        let version =
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))? as usize;
        if version > super::migrations::SCHEMA_VERSION {
            return Err(SqliteError::NewerSchema {
                database: version,
                binary: super::migrations::SCHEMA_VERSION,
            });
        }
        configure(&mut conn, role, sync, memory.is_offline())?;
        super::statement_cache::enable(&conn);
        Ok(conn)
    })
}

/// The admission that every handle passes: its charges, its fixed names and the
/// heap policy. `open` then opens the connection.
fn open_handle<'a>(
    data: &'a DataDir,
    access: FileAccess,
    memory: &SqliteMemory,
    open: impl FnOnce() -> Result<Connection>,
) -> Result<ConnectionHandle<'a>> {
    let reservation = memory.budget().reserve(
        Mechanism::Orch,
        std::mem::size_of::<ConnectionHandle<'_>>() as u64,
    )?;
    let cache = super::statement_cache::reserve(memory)?;
    // SQLite opens these fixed names itself. Inspect without opening/closing
    // them: an outside close would release SQLite's POSIX locks. The locked
    // 0700 root is the protection against replacement between check and open.
    for name in ["orch.db", "orch.db-wal", "orch.db-shm"] {
        match data.root().check_file(name, access) {
            Ok(_) => (),
            Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    memory.admit(data.root())?;
    let heap = if memory.is_offline() {
        Some(super::heap::HeapPolicy::install_with_memory(memory)?)
    } else {
        None
    };
    // From here SQLite itself can refuse for want of heap. Its raw error carries no
    // byte count and the caller sees only a connection failure, so latch it on the
    // shared ledger for the facade to report as a resource refusal.
    let connection = open().inspect_err(|error| memory.observe(error))?;
    Ok(ConnectionHandle {
        connection,
        directory: data,
        _heap: heap,
        memory: memory.clone(),
        _cache: cache,
        _reservation: reservation,
    })
}

pub(super) fn configure(
    conn: &mut Connection,
    role: ConnectionRole,
    sync: Synchronous,
    offline: bool,
) -> Result<()> {
    conn.busy_timeout(std::time::Duration::from_millis(5000))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    let journal: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
    if journal != "wal" {
        return Err(SqliteError::Setting {
            name: "journal_mode",
            expected: "wal".into(),
            actual: journal,
        });
    }
    let sync = match sync {
        Synchronous::Normal => 1,
        Synchronous::Full => 2,
    };
    set_and_check(conn, "synchronous", sync)?;
    set_and_check(conn, "foreign_keys", 1)?;
    check(conn, "busy_timeout", 5000)?;
    if role != ConnectionRole::Reader {
        set_and_check(conn, "wal_autocheckpoint", 0)?;
        if offline {
            set_and_check(conn, "cache_spill", 0)?;
        }
        set_and_check(conn, "fullfsync", 1)?;
        set_and_check(conn, "checkpoint_fullfsync", 1)?;
        conn.set_transaction_behavior(TransactionBehavior::Immediate);
    }
    Ok(())
}

pub(super) fn set_and_check(conn: &Connection, name: &'static str, expected: i64) -> Result<()> {
    conn.pragma_update(None, name, expected)?;
    check(conn, name, expected)
}
fn check(conn: &Connection, name: &'static str, expected: i64) -> Result<()> {
    let actual: i64 = conn.pragma_query_value(None, name, |r| r.get(0))?;
    if actual != expected {
        return Err(SqliteError::Setting {
            name,
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod cache_tests {
    use super::*;
    use crate::import::memory::{Budget, MemoryLimit};

    #[test]
    fn cache_charge_precedes_destination_creation_and_survives_until_close() {
        let tmp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &tmp.path().join("data"),
            &crate::data_dir::Holder {
                kind: crate::data_dir::LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let budget = Budget::new(MemoryLimit::default());
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let before = budget.remaining().unwrap();
        let held = budget
            .reserve(
                Mechanism::Orch,
                before - super::super::statement_cache::BYTES + 1,
            )
            .unwrap();
        assert!(matches!(
            open_connection_with_memory(
                &data,
                ConnectionRole::Writer,
                Synchronous::Normal,
                &memory
            ),
            Err(SqliteError::Memory(_))
        ));
        assert!(!data.database_path().exists());
        drop(held);
        let connection = open_connection_with_memory(
            &data,
            ConnectionRole::Writer,
            Synchronous::Normal,
            &memory,
        )
        .unwrap();
        assert_eq!(
            before - budget.remaining().unwrap(),
            std::mem::size_of::<ConnectionHandle<'_>>() as u64
                + super::super::statement_cache::BYTES
        );
        assert_eq!(
            super::super::statement_cache::query_row(&connection, "SELECT ?1", [7], |row| row
                .get::<_, i64>(0))
            .unwrap(),
            7
        );
        drop(connection);
        assert_eq!(before, budget.remaining().unwrap());
    }
    #[test]
    fn completed_snapshot_keeps_cache_charge_until_connection_close() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("data");
        let data = DataDir::acquire(
            &path,
            &crate::data_dir::Holder {
                kind: crate::data_dir::LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let budget = Budget::new(MemoryLimit::default());
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        drop(
            open_connection_with_memory(
                &data,
                ConnectionRole::Writer,
                Synchronous::Normal,
                &memory,
            )
            .unwrap(),
        );
        let before = budget.remaining().unwrap();
        let held = budget
            .reserve(
                Mechanism::Orch,
                before - super::super::statement_cache::BYTES + 1,
            )
            .unwrap();
        assert!(
            crate::import::completion::ImportSnapshot::open_with_memory(&path, &memory).is_err()
        );
        drop(held);
        let snapshot =
            crate::import::completion::ImportSnapshot::open_with_memory(&path, &memory).unwrap();
        assert!(before - budget.remaining().unwrap() >= super::super::statement_cache::BYTES);
        super::super::statement_cache::query_row(&snapshot.connection, "SELECT 1", [], |_| Ok(()))
            .unwrap();
        drop(snapshot);
        assert_eq!(budget.remaining().unwrap(), before);
    }
}
