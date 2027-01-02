//! Numbered forward-only migrations, applied one transaction at a time.
use super::{ConnectionHandle, ConnectionRole, Result, SqliteError, Synchronous};
use crate::data_dir::DataDir;
use crate::data_dir::backup::restore::manifest::admission::floor;
use crate::data_dir::confined::{ConfinedDir, FileAccess};
use crate::import::memory::{Budget, Mechanism, MemoryFailure, Reservation};
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use rusqlite_migration::{M, Migrations};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::time::{Duration, Instant};

#[cfg(test)]
mod completed_import_tests;
#[cfg(test)]
mod position_indexes;
mod retry_occurrences;

pub const SCHEMA_VERSION: usize = 13;
pub(super) const MAINTENANCE_JOBS: &str = include_str!("migrations/013_maintenance_jobs.sql");
pub(super) const RETRY_DELETION_FACTS: &str =
    include_str!("migrations/012_retry_deletion_facts.sql");
pub const OUTBOUND_IDENTITY: &str = include_str!("migrations/011_outbound_identity.sql");
pub const IMPORT_POSITION_INDEXES: &str =
    include_str!("migrations/010_import_position_indexes.sql");
pub const PEER_RESERVATIONS: &str = include_str!("migrations/009_peer_reservations.sql");
pub const RESTART_SESSIONS: &str = include_str!("migrations/008_restart_sessions.sql");
pub const RETRY_OCCURRENCES: &str = include_str!("migrations/007_retry_occurrences.sql");
pub const MESSAGE_FORMAT: &str = include_str!("migrations/006_message_format.sql");
pub const CONTEXT_CONFIG_TEMPLATE_GOAL: &str =
    include_str!("migrations/005_context_config_template_goal.sql");
pub const AGENT_TEAM_RUN: &str = include_str!("migrations/004_agent_team_run.sql");
pub const TASK_FORMAT: &str = include_str!("migrations/003_task_format.sql");
pub const ATTENTION_FACTS: &str = include_str!("migrations/002_attention_facts.sql");
pub const INITIAL_SCHEMA: &str = include_str!("schema.sql");

#[derive(Debug, Clone, Copy)]
pub struct DiskSpace {
    pub available: u64,
    pub total: u64,
}
impl DiskSpace {
    pub fn read(data: &DataDir) -> Result<Self> {
        let stat = nix::sys::statvfs::fstatvfs(data.root()).map_err(std::io::Error::from)?;
        let block = stat.fragment_size();
        Ok(Self {
            available: capacity_bytes(stat.blocks_available(), block),
            total: capacity_bytes(stat.blocks(), block),
        })
    }
}

// fsblkcnt_t is 32 bits on macOS and 64 bits on Linux.
fn capacity_bytes(blocks: impl Into<u64>, block: u64) -> u64 {
    blocks.into().saturating_mul(block)
}

/// The migrations this binary ships, in version order. `migrate` applies exactly
/// these, so a caller predicting the startup charge shares the same list.
pub const SHIPPED_STEPS: [&str; SCHEMA_VERSION] = [
    INITIAL_SCHEMA,
    ATTENTION_FACTS,
    TASK_FORMAT,
    AGENT_TEAM_RUN,
    CONTEXT_CONFIG_TEMPLATE_GOAL,
    MESSAGE_FORMAT,
    RETRY_OCCURRENCES,
    RESTART_SESSIONS,
    PEER_RESERVATIONS,
    IMPORT_POSITION_INDEXES,
    OUTBOUND_IDENTITY,
    RETRY_DELETION_FACTS,
    MAINTENANCE_JOBS,
];

/// Bytes `apply_migrations` holds while it runs `steps`, or `None` when the
/// checked arithmetic overflows. Shipped SQL text, formatted scripts and
/// hook-owned clones coexist. Add vectors/ledger, bounded manifest readback, hash
/// stack and three directory iterator buffers used by cleanup. No source-dependent
/// catalogue is owned. Pure: reads no destination and allocates nothing.
pub fn startup_working_bytes(steps: &[&str]) -> Option<u64> {
    working_bytes(steps.iter().map(|sql| sql.len() as u64))
}

fn working_bytes(lengths: impl IntoIterator<Item = u64>) -> Option<u64> {
    let mut bytes = 65536u64 + 8192 + 3 * 32768;
    for length in lengths {
        let item = length
            .checked_add(256)
            .and_then(|n| n.checked_mul(4))
            .and_then(|n| {
                n.checked_add(
                    2 * std::mem::size_of::<rusqlite_migration::M<'_>>() as u64
                        + 4 * std::mem::size_of::<i64>() as u64,
                )
            })?;
        bytes = bytes.checked_add(item)?;
    }
    Some(bytes)
}

/// Charge `startup_working_bytes(steps)` to `budget` under the `Orch` mechanism.
/// Overflow is recorded on the ledger like any other checked-arithmetic failure.
/// The charge lasts until the returned guard drops: `apply_migrations` holds it
/// for the whole migration, a prediction drops it after the probe.
pub fn reserve_startup_working(
    budget: &Budget,
    steps: &[&str],
) -> std::result::Result<Reservation, MemoryFailure> {
    reserve_working(budget, startup_working_bytes(steps))
}

fn reserve_working(
    budget: &Budget,
    bytes: Option<u64>,
) -> std::result::Result<Reservation, MemoryFailure> {
    let bytes = bytes.ok_or_else(|| budget.overflow(Mechanism::Orch))?;
    budget.reserve(Mechanism::Orch, bytes)
}

/// Whether the next [`migrate`] of this directory upgrades an existing database,
/// which also saves dispatch off (R44). Ask before that open: afterwards nothing
/// is pending. A directory with no database, or one with no schema yet, has
/// nothing to upgrade, and no database is made.
pub fn upgrade_pending(data: &DataDir) -> Result<bool> {
    if !data.root().has_entry("orch.db".as_ref())? {
        return Ok(false);
    }
    // The writer's role, as the open that follows: a reader cannot put a
    // database that is not yet in WAL mode into it.
    let conn = super::open_connection(data, ConnectionRole::Writer, Synchronous::Normal)?;
    let version = conn.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))? as usize;
    Ok(version > 0 && version < SCHEMA_VERSION)
}

pub fn migrate(data: &DataDir, conn: &mut ConnectionHandle<'_>) -> Result<()> {
    conn.ensure_directory(data)?;
    apply_migrations(data, conn, &SHIPPED_STEPS, DiskSpace::read(data)?)
}

/// A migration set is trusted SQL shipped with the binary, never request input.
/// Disk space is supplied by the startup probe; tests use synthetic capacity.
/// The directory must be the same guard used to open the connection.
pub fn apply_migrations(
    data: &DataDir,
    conn: &mut ConnectionHandle<'_>,
    steps: &[&str],
    space: DiskSpace,
) -> Result<()> {
    conn.ensure_directory(data)?;
    let memory = conn.memory().clone();
    let _working = reserve_startup_working(memory.budget(), steps)?;
    let result = apply_migrations_inner(data, conn.for_migration(), steps, space, &memory);
    if let Err(error) = &result {
        memory.observe(error);
    }
    result
}
fn apply_migrations_inner(
    data: &DataDir,
    conn: &mut Connection,
    steps: &[&str],
    space: DiskSpace,
    memory: &super::SqliteMemory,
) -> Result<()> {
    let version = conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))? as usize;
    if version > steps.len() {
        return Err(SqliteError::NewerSchema {
            database: version,
            binary: steps.len(),
        });
    }
    if version > 0 {
        let mut versions = Vec::with_capacity(version);
        let mut statement =
            conn.prepare("SELECT version FROM schema_migrations ORDER BY version")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            if versions.len() == version {
                return Err(SqliteError::Migration(
                    "schema_migrations disagrees with user_version".into(),
                ));
            }
            versions.push(row.get::<_, i64>(0)?);
        }
        if versions != (1..=version as i64).collect::<Vec<_>>() {
            return Err(SqliteError::Migration(
                "schema_migrations disagrees with user_version".into(),
            ));
        }
    }
    if version == steps.len() {
        return Ok(());
    }
    // Refuse a known-lossy predecessor before any intermediate migration or
    // checked copy. Keep the hook too: it is the migration's transactional guard.
    if version > 0 && steps.iter().skip(version).any(|step| *step == TASK_FORMAT) {
        refuse_lossy_tasks(conn).map_err(preflight_error)?;
    }
    if version > 0
        && steps
            .iter()
            .skip(version)
            .any(|step| *step == AGENT_TEAM_RUN)
    {
        refuse_lossy_entities(conn).map_err(preflight_error)?;
    }
    if version > 0
        && steps
            .iter()
            .skip(version)
            .any(|step| *step == CONTEXT_CONFIG_TEMPLATE_GOAL)
    {
        refuse_lossy_settings(conn).map_err(preflight_error)?;
    }
    if version > 0
        && steps
            .iter()
            .skip(version)
            .any(|step| *step == MESSAGE_FORMAT)
    {
        refuse_lossy_messages(conn).map_err(preflight_error)?;
    }
    // T21 can complete an import without creating a row in projects. The
    // completion key is enough to require a copy and needs no value decoding.
    let holds_project = version > 0
        && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM projects)
                 OR EXISTS(SELECT 1 FROM daemon_config WHERE key GLOB 'import-complete:v1:*')",
            [],
            |row| row.get::<_, bool>(0),
        )?;
    if holds_project {
        let pages = u64::from(conn.pragma_query_value(None, "page_count", |r| r.get::<_, u32>(0))?);
        let page_size =
            u64::from(conn.pragma_query_value(None, "page_size", |r| r.get::<_, u32>(0))?);
        let required = floor(space.total).saturating_add(pages.saturating_mul(page_size));
        if space.available < required {
            return Err(SqliteError::DiskFloor {
                available: space.available,
                required,
            });
        }
        checked_copy(data, conn, version, memory)?;
    }
    // Everything above only reads the destination or refuses; nothing has changed
    // in it. From the journal-mode switch on, the destination may differ, so note
    // it before the first such statement and never clear it (E26 phase).
    let prior_sync: i64 = conn.pragma_query_value(None, "synchronous", |r| r.get(0))?;
    memory.note_destination_write();
    // Offline migrations may spill to a rollback journal rather than grow a
    // whole-table WAL. Ordinary startup keeps its normal WAL policy.
    if memory.is_offline() {
        super::growth::rollback_journal(conn)?;
    }
    let scripts: Vec<String> = steps.iter().enumerate().map(|(i, sql)| format!("{sql};\nINSERT INTO schema_migrations(version, applied_at) VALUES({}, CAST(unixepoch('subsec') * 1000 AS INTEGER));", i+1)).collect();
    // A new database has no saved state. For an upgrade, each committed
    // step must leave dispatch off even if a later step or startup fails.
    let reset_dispatch = move |tx: &rusqlite::Transaction<'_>| {
        if version > 0 {
            super::storage::save_dispatch_off(tx, None).map_err(|error| match error {
                SqliteError::Sql(error) => error.into(),
                error => rusqlite_migration::HookError::Hook(error.to_string()),
            })?;
        }
        Ok(())
    };
    let migrations = Migrations::new(
        scripts
            .iter()
            .zip(steps)
            .map(|(sql, step)| {
                if *step == TASK_FORMAT {
                    // A hook with empty SQL checks the predecessor inside the same
                    // migration transaction, before any schema or ledger change.
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_tasks(tx)?;
                        tx.execute_batch(&sql)?;
                        reset_dispatch(tx)
                    })
                } else if *step == AGENT_TEAM_RUN {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_entities(tx)?;
                        tx.execute_batch(&sql)?;
                        reset_dispatch(tx)
                    })
                } else if *step == CONTEXT_CONFIG_TEMPLATE_GOAL {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_settings(tx)?;
                        tx.execute_batch(&sql)?;
                        reset_dispatch(tx)
                    })
                } else if *step == MESSAGE_FORMAT {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_messages(tx)?;
                        apply_message_format(tx, &sql)?;
                        reset_dispatch(tx)
                    })
                } else if *step == RETRY_OCCURRENCES {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        retry_occurrences::apply(tx, &sql)?;
                        reset_dispatch(tx)
                    })
                } else if version > 0 {
                    M::up_with_hook(sql, reset_dispatch)
                } else {
                    M::up(sql)
                }
            })
            .collect(),
    );
    for target in version + 1..=steps.len() {
        migrations.to_version(conn, target).map_err(|e| match e {
            rusqlite_migration::Error::RusqliteError { err, .. } => SqliteError::Sql(err),
            e => SqliteError::Migration(e.to_string()),
        })?;
    }
    super::connection::configure(
        conn,
        ConnectionRole::Writer,
        if prior_sync == 2 {
            Synchronous::Full
        } else {
            Synchronous::Normal
        },
        memory.is_offline(),
    )?;
    if holds_project && let Err(error) = retain_two(data) {
        // Every migration has already committed. Cleanup cannot undo it or
        // truthfully turn that success into a migration failure.
        tracing::warn!(%error, "could not prune old pre-migration copies after migration committed");
    }
    Ok(())
}

/// A preflight statement failure keeps its typed SQLite error, so `classify` sees
/// SQLITE_CORRUPT, SQLITE_NOTADB or SQLITE_BUSY. Only the intentional row refusal
/// is a `Migration` message: stringifying a statement failure would erase its code.
fn preflight_error(error: rusqlite_migration::HookError) -> SqliteError {
    match error {
        rusqlite_migration::HookError::RusqliteError(error) => SqliteError::Sql(error),
        refusal => SqliteError::Migration(rusqlite_migration::Error::from(refusal).to_string()),
    }
}

// No predecessor task can recover ordered duplicates, absent lists, workspace
// or proof. Do not fabricate a backfill from the value-keyed memberships.
fn refuse_lossy_tasks(tx: &Connection) -> rusqlite_migration::HookResult {
    let mut counts = Vec::new();
    for table in [
        "tasks",
        "task_dependencies",
        "task_labels",
        "task_scopes",
        "task_attachments",
    ] {
        let count: i64 =
            tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
        counts.push((table, count));
    }
    if counts.iter().any(|(_, count)| *count != 0) {
        let summary = counts
            .iter()
            .map(|(table, count)| format!("{table}={count}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(rusqlite_migration::HookError::Hook(format!(
            "task format v1 refuses ambiguous predecessor rows: {summary}"
        )));
    }
    Ok(())
}

// None of these predecessor projections is a lossless entity authority.
// Refuse orphan memberships too; silently dropping them would make loss durable.
fn refuse_lossy_entities(conn: &Connection) -> rusqlite_migration::HookResult {
    let mut counts = Vec::new();
    for table in ["agents", "teams", "team_members", "team_tasks", "runs"] {
        let count: i64 =
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
        counts.push((table, count));
    }
    if counts.iter().any(|(_, count)| *count != 0) {
        let summary = counts
            .iter()
            .map(|(table, count)| format!("{table}={count}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(rusqlite_migration::HookError::Hook(format!(
            "entity format v1 refuses ambiguous predecessor rows: {summary}"
        )));
    }
    Ok(())
}

// The predecessor rows hold neither the original time spellings, the independent
// TTL, positions nor an allocator high-water mark. Never invent them: refuse,
// with counts only, and leave the previous schema and its contents readable.
fn refuse_lossy_settings(conn: &Connection) -> rusqlite_migration::HookResult {
    let mut counts = Vec::new();
    for table in ["context_entries", "project_config", "templates", "goals"] {
        let count: i64 =
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
        counts.push((table, count));
    }
    if counts.iter().any(|(_, count)| *count != 0) {
        let summary = counts
            .iter()
            .map(|(table, count)| format!("{table}={count}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(rusqlite_migration::HookError::Hook(format!(
            "settings entity format v1 refuses ambiguous predecessor rows: {summary}"
        )));
    }
    Ok(())
}

fn refuse_lossy_messages(conn: &Connection) -> rusqlite_migration::HookResult {
    let count: i64 = conn.query_row("SELECT count(*) FROM messages", [], |r| r.get(0))?;
    if count != 0 {
        return Err(rusqlite_migration::HookError::Hook(format!(
            "message entity format v1 refuses ambiguous predecessor rows: messages={count}"
        )));
    }
    Ok(())
}

fn apply_message_format(conn: &Connection, sql: &str) -> rusqlite_migration::HookResult {
    let (create, replace) = sql
        .split_once("-- Copy sibling rows here, inside the registry hook, before any DROP.")
        .expect("shipped Message migration has a copy boundary");
    conn.execute_batch(create)?;
    for (table, order) in [
        ("entity_details", "project_id,family,key_form,entity_key"),
        (
            "entity_blob_refs",
            "project_id,family,key_form,entity_key,locator,ordinal",
        ),
    ] {
        let mut copied = 0i64;
        loop {
            // The source cannot change inside this transaction. Each statement
            // copies at most 256 rows without materializing their text in Rust.
            let mut copy = conn.prepare(&format!("INSERT INTO {table}_message SELECT * FROM {table} ORDER BY {order} LIMIT 256 OFFSET ?1"))?;
            copy.raw_bind_parameter(1, copied)?;
            let count = copy.raw_execute()?;
            copied += count as i64;
            if count < 256 {
                break;
            }
        }
        let equal: bool = conn.query_row(
            &format!("SELECT (SELECT count(*) FROM {table}) = (SELECT count(*) FROM {table}_message) AND NOT EXISTS (SELECT * FROM {table} EXCEPT SELECT * FROM {table}_message) AND NOT EXISTS (SELECT * FROM {table}_message EXCEPT SELECT * FROM {table})"),
            [], |r| r.get(0),
        )?;
        if !equal {
            return Err(rusqlite_migration::HookError::Hook(format!(
                "message entity format v1 sibling copy differs: {table}"
            )));
        }
    }
    conn.execute_batch(replace)?;
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    kind: String,
    schema_version: usize,
    files: Vec<BackupFile>,
}
#[derive(Debug, Serialize, Deserialize)]
struct BackupFile {
    name: String,
    size: u64,
    sha256: String,
}

fn hash_file(dir: &ConfinedDir) -> Result<(u64, String)> {
    let mut file = dir.open_file("orch.db", FileAccess::Untrusted)?;
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buf = [0u8; 65536];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        size += n as u64;
        hash.update(&buf[..n]);
    }
    Ok((size, format!("{:x}", hash.finalize())))
}

// The backup contract needs exactly one `ok`, not an owned diagnostic for
// every damaged page. Refuse with bounded text even for large SQLite messages.
fn check_integrity_rows(rows: &mut rusqlite::Rows<'_>) -> Result<()> {
    let first_ok = match rows.next()? {
        Some(row) => row.get_ref(0)? == rusqlite::types::ValueRef::Text(b"ok"),
        None => false,
    };
    if !first_ok || rows.next()?.is_some() {
        return Err(SqliteError::Backup(
            "integrity_check: expected exactly one ok row (details omitted)".into(),
        ));
    }
    Ok(())
}

fn checked_copy(
    data: &DataDir,
    source: &Connection,
    version: usize,
    memory: &super::SqliteMemory,
) -> Result<()> {
    let _logs = memory.budget().reserve(
        crate::import::memory::Mechanism::Log,
        super::growth::ALLOWANCE + super::memory::SHM_ALLOWANCE,
    )?;
    let (name, dir, path) = data
        .create_migration_backup(version)
        .map_err(|e| SqliteError::Backup(e.to_string()))?;
    let copy = || -> Result<()> {
        let _heap = if memory.is_offline() {
            Some(super::heap::HeapPolicy::install_with_memory(memory)?)
        } else {
            None
        };
        let mut dest = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        if memory.is_offline() {
            super::heap::HeapPolicy::early_connection(&dest)?;
            super::growth::rollback_journal(&dest)?;
        }
        {
            let backup = Backup::new(source, &mut dest)?;
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match backup.step(128)? {
                    StepResult::Done => break,
                    StepResult::More => (),
                    StepResult::Busy | StepResult::Locked => {
                        if Instant::now() >= deadline {
                            return Err(SqliteError::Backup(
                                "online copy stayed busy for 5 seconds".into(),
                            ));
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    _ => return Err(SqliteError::Backup("unknown online copy result".into())),
                }
            }
        }
        let mut statement = dest.prepare("PRAGMA integrity_check")?;
        check_integrity_rows(&mut statement.query([])?)?;
        drop(statement);
        dest.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        dest.close().map_err(|(_, e)| e)?;
        dir.open_file("orch.db", FileAccess::Modify)?.sync_all()?;
        let (size, sha256) = hash_file(&dir)?;
        let manifest = Manifest {
            kind: "database_only".into(),
            schema_version: version,
            files: vec![BackupFile {
                name: "orch.db".into(),
                size,
                sha256,
            }],
        };
        let mut file = dir.create_file("manifest.json")?;
        file.write_all(&serde_json::to_vec(&manifest).map_err(std::io::Error::other)?)?;
        file.sync_all()?;
        dir.sync()?;
        data.root().open_dir("backups")?.sync()?;
        // Read independently from the descriptors, not the values just written.
        let mut bytes = Vec::new();
        dir.open_file("manifest.json", FileAccess::Untrusted)?
            .take(4097)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 4096 {
            return Err(SqliteError::Backup("manifest exceeds 4096 bytes".into()));
        }
        let read: Manifest =
            serde_json::from_slice(&bytes).map_err(|e| SqliteError::Backup(e.to_string()))?;
        let (size, hash) = hash_file(&dir)?;
        if read.kind != "database_only"
            || read.schema_version != version
            || read.files.len() != 1
            || read.files[0].name != "orch.db"
            || read.files[0].size != size
            || read.files[0].sha256 != hash
        {
            return Err(SqliteError::Backup("manifest does not match copy".into()));
        }
        Ok(())
    };
    if let Err(error) = copy() {
        // Only this attempt's fixed entries are scratch. Never sweep arbitrary
        // names or another backup when cleaning a failed copy.
        for name in ["orch.db-wal", "orch.db-shm", "manifest.json", "orch.db"] {
            let _ = dir.remove_file(name);
        }
        let _ = data.root().open_dir("backups")?.remove_dir(name);
        return Err(error);
    }
    Ok(())
}

// At most two borrowed directory entries are recognized; unknown/partial copies stay.
fn complete_copy(dir: &ConfinedDir) -> Result<bool> {
    let mut entries = dir.entries()?;
    let (mut manifest, mut database) = (false, false);
    for entry in entries.iter() {
        let entry = entry.map_err(std::io::Error::from)?;
        match entry.file_name().to_bytes() {
            b"." | b".." => {}
            b"manifest.json" if !manifest => manifest = true,
            b"orch.db" if !database => database = true,
            _ => return Ok(false),
        }
    }
    Ok(manifest && database)
}

fn copy_timestamp(name: &std::ffi::OsStr) -> Option<u128> {
    let rest = name.to_str()?.strip_prefix("pre-migration-v")?;
    let (version, at) = rest.split_once('-')?;
    version.parse::<usize>().ok()?;
    at.parse().ok()
}

// Linux local filesystems used by this prototype have NAME_MAX=255.
struct RetainedCopy {
    at: u128,
    bytes: [u8; 255],
    len: usize,
}
impl RetainedCopy {
    fn new(at: u128, name: &std::ffi::OsStr) -> Result<Self> {
        use std::os::unix::ffi::OsStrExt;
        let name = name.as_bytes();
        if name.len() > 255 {
            return Err(SqliteError::Backup(
                "migration copy name exceeds native bound".into(),
            ));
        }
        let mut value = Self {
            at,
            bytes: [0; 255],
            len: name.len(),
        };
        value.bytes[..name.len()].copy_from_slice(name);
        Ok(value)
    }
    fn name(&self) -> &std::ffi::OsStr {
        use std::os::unix::ffi::OsStrExt;
        std::ffi::OsStr::from_bytes(&self.bytes[..self.len])
    }
    fn key(&self) -> (u128, &std::ffi::OsStr) {
        (self.at, self.name())
    }
}

#[cfg(test)]
std::thread_local! { static RETENTION_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
fn retention_entries(backups: &ConfinedDir) -> Result<nix::dir::Dir> {
    #[cfg(test)]
    RETENTION_SCANS.with(|count| count.set(count.get() + 1));
    Ok(backups.entries()?)
}

fn retain_two(data: &DataDir) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let backups = data.root().open_dir("backups")?;
    let mut top: [Option<RetainedCopy>; 2] = [None, None];
    let mut entries = retention_entries(&backups)?;
    for entry in entries.iter() {
        let entry = entry.map_err(std::io::Error::from)?;
        let name = std::ffi::OsStr::from_bytes(entry.file_name().to_bytes());
        let Some(at) = copy_timestamp(name) else {
            continue;
        };
        let Ok(dir) = backups.open_dir(name) else {
            continue;
        };
        if !complete_copy(&dir)? {
            continue;
        }
        let mut candidate = Some(RetainedCopy::new(at, name)?);
        // Stable timestamp sort of the old lexical list equals this tuple order.
        for slot in &mut top {
            if slot.as_ref().map(RetainedCopy::key) < candidate.as_ref().map(RetainedCopy::key) {
                std::mem::swap(slot, &mut candidate);
            }
        }
    }
    drop(entries);
    // The second pass deletes eligible old copies in directory order. Success
    // retains the same newest pair; a failure stops with a directory-dependent
    // subset removed, not an oldest-first prefix. Names stay bounded regardless
    // of backup count, and no catalogue or additional sidecar is created.
    let mut entries = retention_entries(&backups)?;
    for entry in entries.iter() {
        let entry = entry.map_err(std::io::Error::from)?;
        let name = std::ffi::OsStr::from_bytes(entry.file_name().to_bytes());
        if copy_timestamp(name).is_none() || top.iter().flatten().any(|keep| keep.name() == name) {
            continue;
        }
        let Ok(dir) = backups.open_dir(name) else {
            continue;
        };
        if !complete_copy(&dir)? {
            continue;
        }
        // Recheck immediately before deleting only the recognized components.
        if !complete_copy(&dir)? {
            return Err(SqliteError::Backup(
                "unexpected entry in old migration copy".into(),
            ));
        }
        dir.remove_file("orch.db")?;
        dir.remove_file("manifest.json")?;
        backups.remove_dir(name)?;
    }
    drop(entries);
    backups.sync()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::{Class, FatalCause, Role, classify, open_connection, test_data};

    #[test]
    fn restart_session_migration_is_additive_and_reopens() {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        drop(conn);
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let count: i64 = conn.query_row("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('restart_sessions','restart_head','restart_bindings')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 3, "restart persistence tables must survive reopen");
    }

    #[test]
    fn restart_session_upgrade_preserves_v7_rows_and_rolls_back_late_ledger_failure() {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let steps = [
            INITIAL_SCHEMA,
            ATTENTION_FACTS,
            TASK_FORMAT,
            AGENT_TEAM_RUN,
            CONTEXT_CONFIG_TEMPLATE_GOAL,
            MESSAGE_FORMAT,
            RETRY_OCCURRENCES,
            RESTART_SESSIONS,
        ];
        apply_migrations(&data, &mut conn, &steps[..7], plenty()).unwrap();
        conn.execute(
            "INSERT INTO projects VALUES('p','p','synthetic','active',0,1)",
            [],
        )
        .unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_restart_ledger BEFORE INSERT ON schema_migrations WHEN NEW.version=8 BEGIN SELECT RAISE(ABORT,'synthetic_restart_ledger_failure'); END;").unwrap();
        let error = apply_migrations(&data, &mut conn, &steps, plenty()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("synthetic_restart_ledger_failure"),
            "{error:?}"
        );
        drop(conn);
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let state: (i64,i64,i64) = conn.query_row("SELECT (SELECT user_version FROM pragma_user_version),(SELECT count(*) FROM schema_migrations),(SELECT count(*) FROM sqlite_schema WHERE name IN ('restart_sessions','restart_head','restart_bindings'))", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(state, (7, 7, 0));
        conn.execute_batch("DROP TRIGGER refuse_restart_ledger")
            .unwrap();
        apply_migrations(&data, &mut conn, &steps, plenty()).unwrap();
        assert_eq!(
            conn.query_row::<String, _, _>("SELECT name FROM projects WHERE id='p'", [], |r| r
                .get(0))
                .unwrap(),
            "synthetic"
        );
        assert_eq!(
            conn.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0))
                .unwrap(),
            8
        );
        assert_eq!(
            conn.query_row::<i64, _, _>("SELECT count(*) FROM restart_bindings", [], |r| r.get(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn only_an_existing_older_database_has_an_upgrade_pending() {
        let (_tmp, data) = test_data();
        assert!(!upgrade_pending(&data).expect("no database"));
        assert!(!data.database_path().exists(), "the probe made a database");

        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("an empty database");
        assert!(!upgrade_pending(&data).expect("no schema yet"));
        apply_migrations(
            &data,
            &mut conn,
            &SHIPPED_STEPS[..SCHEMA_VERSION - 1],
            plenty(),
        )
        .expect("the predecessor schema");
        drop(conn);
        assert!(upgrade_pending(&data).expect("the predecessor"));

        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the predecessor again");
        migrate(&data, &mut conn).expect("the upgrade");
        drop(conn);
        assert!(!upgrade_pending(&data).expect("the current schema"));
    }

    fn plenty() -> DiskSpace {
        DiskSpace {
            available: 100 * 1024 * 1024 * 1024,
            total: 200 * 1024 * 1024 * 1024,
        }
    }

    // Neither total is a multiple of 20 bytes: above 100 GiB the 5 percent is
    // the floor and rounds up, below it the floor is 5 GiB.
    const LARGE: (u64, u64) = ((200 << 30) + 1, (10 << 30) + 1);
    const SMALL: (u64, u64) = ((50 << 30) + 1, 5 << 30);

    /// Upgrade a database that holds a project with `short` bytes less than the
    /// floor and the database's size free (R85).
    fn upgrade_at_the_floor((total, floor): (u64, u64), short: u64) {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        apply_migrations(&data, &mut conn, &[INITIAL_SCHEMA], plenty()).unwrap();
        conn.execute(
            "INSERT INTO projects VALUES('p','p','synthetic','active',0,1)",
            [],
        )
        .unwrap();
        let state = |conn: &ConnectionHandle<'_>| -> (i64, i64, String) {
            conn.query_row(
                "SELECT (SELECT user_version FROM pragma_user_version), (SELECT count(*) FROM schema_migrations), (SELECT group_concat(name) FROM (SELECT name FROM sqlite_schema ORDER BY name))",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
        };
        let before = state(&conn);
        let database: u64 = conn
            .query_row(
                "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            .try_into()
            .unwrap();
        let available = floor + database - short;
        let result = apply_migrations(
            &data,
            &mut conn,
            &[INITIAL_SCHEMA, "CREATE TABLE successor(value INTEGER)"],
            DiskSpace { available, total },
        );
        let copies = data.root().open_dir("backups").unwrap().list().unwrap();
        if short == 0 {
            result.expect("the floor and the database are free");
            assert_eq!((state(&conn).0, state(&conn).1), (2, 2));
            assert_eq!(copies.len(), 1);
        } else {
            let error = result.expect_err("one byte short of the floor");
            assert!(
                matches!(error, SqliteError::DiskFloor { available: a, required } if a == available && required == floor + database),
                "{error:?}"
            );
            assert_eq!(state(&conn), before);
            assert!(copies.is_empty());
        }
    }

    #[test]
    fn a_large_filesystem_one_byte_short_of_the_rounded_up_floor_refuses_and_changes_nothing() {
        upgrade_at_the_floor(LARGE, 1);
    }

    #[test]
    fn a_large_filesystem_at_the_rounded_up_floor_migrates() {
        upgrade_at_the_floor(LARGE, 0);
    }

    #[test]
    fn a_small_filesystem_one_byte_short_of_the_five_gib_floor_refuses_and_changes_nothing() {
        upgrade_at_the_floor(SMALL, 1);
    }

    #[test]
    fn a_small_filesystem_at_the_five_gib_floor_migrates() {
        upgrade_at_the_floor(SMALL, 0);
    }

    #[test]
    fn task_format_hook_refuses_late_predecessor_and_preserves_committed_intermediate() {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        // Starting at zero skips preflight. A trusted synthetic second step
        // creates an orphan membership after 001 commits; only 003's hook
        // can refuse it. No shipped migration SQL is changed.
        let intermediate = "CREATE TABLE committed_marker(value TEXT); INSERT INTO committed_marker VALUES('kept'); INSERT INTO task_labels VALUES('p','synthetic-task','synthetic-label');";
        let error = apply_migrations(
            &data,
            &mut conn,
            &[INITIAL_SCHEMA, intermediate, TASK_FORMAT],
            plenty(),
        )
        .unwrap_err();
        assert!(matches!(error, SqliteError::Migration(_)), "{error:?}");
        assert!(error.to_string().contains("task_labels=1"), "{error}");
        assert!(!error.to_string().contains("synthetic-"), "{error}");
        assert_eq!(
            classify(&error).leaves(),
            &[(Role::Operation, Class::Ordinary)]
        );
        // The durable predecessor, its ledger and 003's absent tables form
        // one atomic refusal contract, including after closing and reopening.
        drop(conn);
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let state: (i64, String, i64, i64, String) = conn.query_row(
            "SELECT (SELECT user_version FROM pragma_user_version), (SELECT group_concat(version, ',') FROM (SELECT version FROM schema_migrations ORDER BY version)), (SELECT count(*) FROM sqlite_schema WHERE name IN ('task_details','task_blob_refs','task_blob_refs_by_hash')), (SELECT count(*) FROM task_labels WHERE project_id='p' AND task_id='synthetic-task' AND label='synthetic-label'), (SELECT value FROM committed_marker)",
            [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        ).unwrap();
        assert_eq!(state, (2, "1,2".into(), 0, 1, "kept".into()));
        assert!(
            data.root()
                .open_dir("backups")
                .unwrap()
                .list()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn task_format_preflight_statement_error_keeps_its_sqlite_category() {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        apply_migrations(&data, &mut conn, &[INITIAL_SCHEMA], plenty()).unwrap();
        // A malformed synthetic predecessor makes the actual preflight SELECT
        // fail. This must differ structurally from the intentional row refusal.
        conn.execute_batch("DROP TABLE task_labels").unwrap();
        let error = apply_migrations(
            &data,
            &mut conn,
            &[INITIAL_SCHEMA, ATTENTION_FACTS, TASK_FORMAT],
            plenty(),
        )
        .unwrap_err();
        assert!(
            matches!(error, SqliteError::Sql(rusqlite::Error::SqliteFailure(ref code, _)) if code.extended_code == rusqlite::ffi::SQLITE_ERROR),
            "preflight lost its SQLite category: {error:?}"
        );
        assert_eq!(
            classify(&error).leaves(),
            &[(Role::Operation, Class::Transient)],
            "{error:?}"
        );
    }

    #[test]
    fn entity_format_preflight_statement_error_keeps_its_sqlite_category() {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        apply_migrations(&data, &mut conn, &[INITIAL_SCHEMA], plenty()).unwrap();
        conn.execute_batch("DROP TABLE team_tasks").unwrap();
        let error = apply_migrations(
            &data,
            &mut conn,
            &[INITIAL_SCHEMA, ATTENTION_FACTS, AGENT_TEAM_RUN],
            plenty(),
        )
        .unwrap_err();
        assert!(
            matches!(error, SqliteError::Sql(rusqlite::Error::SqliteFailure(ref code, _)) if code.extended_code == rusqlite::ffi::SQLITE_ERROR),
            "preflight lost its SQLite category: {error:?}"
        );
        assert_eq!(
            classify(&error).leaves(),
            &[(Role::Operation, Class::Transient)],
            "{error:?}"
        );
    }

    #[test]
    fn settings_format_preflight_statement_error_keeps_its_sqlite_category() {
        let steps = [
            INITIAL_SCHEMA,
            ATTENTION_FACTS,
            TASK_FORMAT,
            AGENT_TEAM_RUN,
            CONTEXT_CONFIG_TEMPLATE_GOAL,
        ];
        for version in [1, 4] {
            let (_tmp, data) = test_data();
            let mut conn =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            apply_migrations(&data, &mut conn, &steps[..version], plenty()).unwrap();
            conn.execute_batch("DROP TABLE templates").unwrap();
            let error = apply_migrations(&data, &mut conn, &steps, plenty()).unwrap_err();
            assert!(
                matches!(&error, SqliteError::Sql(rusqlite::Error::SqliteFailure(code, _)) if code.extended_code == rusqlite::ffi::SQLITE_ERROR),
                "v{version} preflight lost its SQLite category: {error:?}"
            );
            assert_eq!(
                classify(&error).leaves(),
                &[(Role::Operation, Class::Transient)],
                "{error:?}"
            );
            assert_eq!(
                conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                version as i64
            );
        }
    }

    #[test]
    fn preflight_refusal_stays_an_ordinary_migration_message() {
        let error = preflight_error(rusqlite_migration::HookError::Hook(
            "task format v1 refuses ambiguous predecessor rows: tasks=1".into(),
        ));
        assert!(
            matches!(&error, SqliteError::Migration(message) if message.contains("tasks=1")),
            "{error:?}"
        );
        assert_eq!(
            classify(&error).leaves(),
            &[(Role::Operation, Class::Ordinary)]
        );
    }

    // The mapping seam takes the hook's own error type, so each SQLite category is
    // injected without an unsafe SQLite callback. These prove the classifier
    // sees the category; the real SQLITE_ERROR tests above prove an actual
    // statement failure reaches the seam.
    fn injected(code: i32) -> rusqlite_migration::HookError {
        rusqlite_migration::HookError::RusqliteError(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            Some("synthetic".into()),
        ))
    }

    #[test]
    fn preflight_statement_categories_classify_fatal_and_transient() {
        for (code, expected) in [
            (
                rusqlite::ffi::SQLITE_CORRUPT,
                Class::Fatal(FatalCause::SqliteCorrupt),
            ),
            (
                rusqlite::ffi::SQLITE_NOTADB,
                Class::Fatal(FatalCause::SqliteNotADatabase),
            ),
            (rusqlite::ffi::SQLITE_BUSY, Class::Transient),
        ] {
            let error = preflight_error(injected(code));
            assert!(
                matches!(&error, SqliteError::Sql(rusqlite::Error::SqliteFailure(failure, _)) if failure.extended_code == code),
                "{error:?}"
            );
            assert_eq!(
                classify(&error).leaves(),
                &[(Role::Operation, expected)],
                "{error:?}"
            );
        }
    }
    #[test]
    fn message_copy_verification_and_late_sql_failure_roll_back_the_rebuild() {
        for corrupt in [true, false] {
            let mut conn = Connection::open_in_memory().unwrap();
            for sql in [
                INITIAL_SCHEMA,
                ATTENTION_FACTS,
                TASK_FORMAT,
                AGENT_TEAM_RUN,
                CONTEXT_CONFIG_TEMPLATE_GOAL,
            ] {
                conn.execute_batch(sql).unwrap();
            }
            conn.execute(
                "INSERT INTO entity_details VALUES('p','agent',0,'a',1,'{}',2,?1)",
                ["0".repeat(64)],
            )
            .unwrap();
            let schema: String = conn
                .query_row(
                    "SELECT group_concat(sql) FROM (SELECT sql FROM sqlite_schema ORDER BY name)",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let sql = if corrupt {
                MESSAGE_FORMAT.replace("-- Copy sibling rows here", "CREATE TRIGGER damage_copy AFTER INSERT ON entity_details_message BEGIN UPDATE entity_details_message SET detail='[]'; END;\n-- Copy sibling rows here")
            } else {
                MESSAGE_FORMAT.replace(
                    "DROP TABLE messages;",
                    "SELECT * FROM missing_message_migration_table; DROP TABLE messages;",
                )
            };
            let tx = conn.transaction().unwrap();
            let error = apply_message_format(&tx, &sql).unwrap_err();
            if corrupt {
                assert!(
                    matches!(&error, rusqlite_migration::HookError::Hook(message) if message.contains("sibling copy differs: entity_details")),
                    "{error:?}"
                );
            } else {
                assert!(
                    matches!(&error, rusqlite_migration::HookError::RusqliteError(rusqlite::Error::SqliteFailure(_, Some(message))) if message.contains("missing_message_migration_table")),
                    "{error:?}"
                );
            }
            tx.rollback().unwrap();
            assert_eq!(
                conn.query_row::<String, _, _>(
                    "SELECT group_concat(sql) FROM (SELECT sql FROM sqlite_schema ORDER BY name)",
                    [],
                    |r| r.get(0)
                )
                .unwrap(),
                schema
            );
            assert_eq!(
                conn.query_row::<String, _, _>("SELECT detail FROM entity_details", [], |r| r
                    .get(0))
                    .unwrap(),
                "{}"
            );
        }
    }

    #[test]
    fn message_format_preflight_statement_error_keeps_its_sqlite_category() {
        let steps = [
            INITIAL_SCHEMA,
            ATTENTION_FACTS,
            TASK_FORMAT,
            AGENT_TEAM_RUN,
            CONTEXT_CONFIG_TEMPLATE_GOAL,
            MESSAGE_FORMAT,
        ];
        for version in [1, 5] {
            let (_tmp, data) = test_data();
            let mut conn =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            apply_migrations(&data, &mut conn, &steps[..version], plenty()).unwrap();
            conn.execute_batch("DROP TABLE messages").unwrap();
            let error = apply_migrations(&data, &mut conn, &steps, plenty()).unwrap_err();
            assert!(
                matches!(&error, SqliteError::Sql(rusqlite::Error::SqliteFailure(code, _)) if code.extended_code == rusqlite::ffi::SQLITE_ERROR),
                "v{version} preflight lost its SQLite category: {error:?}"
            );
            assert_eq!(
                classify(&error).leaves(),
                &[(Role::Operation, Class::Transient)]
            );
            assert_eq!(
                conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                version as i64
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM schema_migrations", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                version as i64
            );
            assert!(
                data.root()
                    .open_dir("backups")
                    .unwrap()
                    .list()
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[test]
    fn message_registry_late_ledger_failure_rolls_back_copied_rows_and_ddl() {
        let (_tmp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let steps = [
            INITIAL_SCHEMA,
            ATTENTION_FACTS,
            TASK_FORMAT,
            AGENT_TEAM_RUN,
            CONTEXT_CONFIG_TEMPLATE_GOAL,
            MESSAGE_FORMAT,
        ];
        apply_migrations(&data, &mut conn, &steps[..5], plenty()).unwrap();
        conn.execute(
            "INSERT INTO entity_details VALUES('p','agent',0,'a',1,'{}',2,?1)",
            ["0".repeat(64)],
        )
        .unwrap();
        // The ledger is appended after the real hook copies and replaces both
        // sibling tables. Refuse that final statement through SQLite itself.
        conn.execute_batch("CREATE TRIGGER refuse_message_ledger BEFORE INSERT ON schema_migrations WHEN NEW.version=6 BEGIN SELECT RAISE(ABORT,'synthetic_message_ledger_failure'); END;").unwrap();
        let schema: String = conn
            .query_row(
                "SELECT group_concat(sql) FROM (SELECT sql FROM sqlite_schema ORDER BY name)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let error = apply_migrations(&data, &mut conn, &steps, plenty()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("synthetic_message_ledger_failure"),
            "{error:?}"
        );
        drop(conn);
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        assert_eq!(
            conn.query_row::<String, _, _>(
                "SELECT group_concat(sql) FROM (SELECT sql FROM sqlite_schema ORDER BY name)",
                [],
                |r| r.get(0)
            )
            .unwrap(),
            schema
        );
        assert_eq!(
            conn.query_row::<String, _, _>("SELECT detail FROM entity_details", [], |r| r.get(0))
                .unwrap(),
            "{}"
        );
        assert_eq!(
            conn.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0))
                .unwrap(),
            5
        );
        assert_eq!(
            conn.query_row::<i64, _, _>("SELECT count(*) FROM schema_migrations", [], |r| r.get(0))
                .unwrap(),
            5
        );
        assert_eq!(
            conn.query_row::<i64, _, _>(
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '%_message'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
            0
        );
    }
}

#[cfg(test)]
#[path = "migrations/reservation_tests.rs"]
mod reservation_tests;

#[cfg(test)]
mod builtin25_stream_tests {
    use super::*;
    use crate::sqlite::test_data;
    use std::os::unix::fs::symlink;

    fn copy(backups: &ConfinedDir, name: &str, complete: bool) {
        let dir = backups.create_dir(name).unwrap();
        dir.create_file("orch.db").unwrap();
        if complete {
            dir.create_file("manifest.json").unwrap();
        }
    }

    #[test]
    fn retention_directory_scans_are_independent_of_backup_count() {
        for count in [4, 32] {
            let (_temp, data) = test_data();
            let backups = data.root().open_dir("backups").unwrap();
            for at in 0..count {
                copy(&backups, &format!("pre-migration-v1-{at}"), true);
            }
            RETENTION_SCANS.with(|n| n.set(0));
            retain_two(&data).unwrap();
            assert_eq!(
                RETENTION_SCANS.with(|n| n.get()),
                2,
                "two directory passes for {count} backups"
            );
            assert_eq!(backups.list().unwrap().len(), 2);
        }
    }

    #[test]
    fn retention_matches_stable_baseline_order_and_preserves_partial_copies() {
        let (temp, data) = test_data();
        eprintln!(
            "RetainedCopy={} Option={} top={} bytes",
            std::mem::size_of::<RetainedCopy>(),
            std::mem::size_of::<Option<RetainedCopy>>(),
            std::mem::size_of::<[Option<RetainedCopy>; 2]>()
        );
        let backups = data.root().open_dir("backups").unwrap();
        for i in (0..512).rev() {
            copy(&backups, &format!("pre-migration-v{i}-{}", i % 5), true);
        }
        copy(
            &backups,
            &format!("pre-migration-v{}1-9", "0".repeat(237)),
            true,
        );
        copy(&backups, "pre-migration-v999-999", false);
        copy(&backups, "unknown", true);
        let outside = temp.path().join("outside-dir");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("sentinel"), b"outside kept").unwrap();
        symlink(
            &outside,
            temp.path().join("data/backups/pre-migration-v99-9999"),
        )
        .unwrap();
        let extra = backups.create_dir("pre-migration-v2-777").unwrap();
        for i in 0..512 {
            extra.create_file(format!("unexpected-{i}")).unwrap();
        }
        let before = backups.list().unwrap();
        let mut old: Vec<_> = before
            .iter()
            .filter_map(|name| {
                let at = copy_timestamp(name)?;
                let dir = backups.open_dir(name).ok()?;
                (dir.list().unwrap()
                    == [
                        std::ffi::OsString::from("manifest.json"),
                        std::ffi::OsString::from("orch.db"),
                    ])
                .then(|| (at, name.clone()))
            })
            .collect();
        old.sort_by_key(|row| row.0);
        let keep: Vec<_> = old.iter().rev().take(2).map(|r| r.1.clone()).collect();
        retain_two(&data).unwrap();
        let remaining = backups.list().unwrap();
        assert_eq!(remaining.len(), 6);
        assert_eq!(
            std::fs::read(outside.join("sentinel")).unwrap(),
            b"outside kept"
        );
        for name in keep {
            assert!(remaining.contains(&name));
        }
        for name in ["pre-migration-v999-999", "unknown", "pre-migration-v2-777"] {
            assert!(remaining.contains(&name.into()));
        }
        retain_two(&data).unwrap();
        assert_eq!(backups.list().unwrap(), remaining);
    }

    #[test]
    fn retention_error_stops_without_an_oldest_first_prefix_guarantee() {
        let (temp, data) = test_data();
        let backups = data.root().open_dir("backups").unwrap();
        for i in (0..5).rev() {
            copy(&backups, &format!("pre-migration-v{i}-1"), true);
        }
        let outside = temp.path().join("outside");
        std::fs::write(&outside, b"kept").unwrap();
        let poison = backups.open_dir("pre-migration-v1-1").unwrap();
        poison.remove_file("orch.db").unwrap();
        symlink(
            &outside,
            temp.path().join("data/backups/pre-migration-v1-1/orch.db"),
        )
        .unwrap();
        assert!(retain_two(&data).is_err());
        // No assumed enumeration order: either eligible old complete copy
        // can have been removed before the failing candidate was visited.
        for i in [0, 2] {
            if let Ok(dir) = backups.open_dir(format!("pre-migration-v{i}-1")) {
                assert!(complete_copy(&dir).unwrap());
            }
        }
        for i in [1, 3, 4] {
            assert!(backups.open_dir(format!("pre-migration-v{i}-1")).is_ok());
        }
        assert!(
            poison
                .check_file("manifest.json", FileAccess::Untrusted)
                .is_ok()
        );
        assert_eq!(std::fs::read(outside).unwrap(), b"kept");
    }

    #[test]
    fn cleanup_stays_confined_and_refuses_linked_file() {
        let (temp, data) = test_data();
        let backups = data.root().open_dir("backups").unwrap();
        for i in 0..3 {
            copy(&backups, &format!("pre-migration-v1-{i}"), true);
        }
        let outside = temp.path().join("outside");
        std::fs::write(&outside, b"kept").unwrap();
        let old = backups.open_dir("pre-migration-v1-0").unwrap();
        old.remove_file("orch.db").unwrap();
        symlink(
            &outside,
            temp.path().join("data/backups/pre-migration-v1-0/orch.db"),
        )
        .unwrap();
        assert!(retain_two(&data).is_err());
        assert_eq!(std::fs::read(outside).unwrap(), b"kept");
        assert!(backups.open_dir("pre-migration-v1-1").is_ok());
        assert!(backups.open_dir("pre-migration-v1-2").is_ok());
    }
}

#[cfg(test)]
mod integrity_diagnostic_tests {
    use super::*;

    #[test]
    fn integrity_failure_diagnostic_does_not_copy_large_rows() {
        let conn = Connection::open_in_memory().unwrap();
        let text = "corrupt\"\\\n".repeat(131072);
        let mut statement = conn.prepare("SELECT ?1 UNION ALL SELECT ?1").unwrap();
        let error = check_integrity_rows(&mut statement.query([text]).unwrap()).unwrap_err();
        assert!(matches!(error, SqliteError::Backup(_)));
        assert!(
            error.to_string().len() <= 128,
            "diagnostic grew with row text"
        );
    }

    #[test]
    fn integrity_requires_exactly_one_ok_row() {
        let conn = Connection::open_in_memory().unwrap();
        for (sql, valid) in [
            ("SELECT 'ok'", true),
            ("SELECT 'ok' WHERE 0", false),
            ("SELECT 'ok' UNION ALL SELECT 'ok'", false),
            ("SELECT 'OK'", false),
            ("SELECT NULL", false),
            ("SELECT 1", false),
        ] {
            let mut statement = conn.prepare(sql).unwrap();
            assert_eq!(
                check_integrity_rows(&mut statement.query([]).unwrap()).is_ok(),
                valid,
                "{sql}"
            );
        }
    }
}

#[cfg(test)]
mod startup_accounting_tests {
    use super::*;
    use crate::import::memory::MemoryLimit;

    const FIXED: u64 = 65536 + 8192 + 3 * 32768;
    fn per_step(length: u64) -> u64 {
        4 * (length + 256) + 2 * std::mem::size_of::<M<'_>>() as u64 + 4 * 8
    }

    #[test]
    fn the_shipped_list_is_every_numbered_step_in_order() {
        assert_eq!(SHIPPED_STEPS.len(), SCHEMA_VERSION);
        assert_eq!(SHIPPED_STEPS[0], INITIAL_SCHEMA);
        assert_eq!(
            &SHIPPED_STEPS[9..],
            &[
                IMPORT_POSITION_INDEXES,
                OUTBOUND_IDENTITY,
                RETRY_DELETION_FACTS,
                MAINTENANCE_JOBS
            ]
        );
        assert_eq!(SHIPPED_STEPS[2], TASK_FORMAT);
    }

    #[test]
    fn the_charge_is_the_fixed_part_plus_four_copies_and_overhead_of_each_step() {
        assert_eq!(startup_working_bytes(&[]), Some(FIXED));
        assert_eq!(
            startup_working_bytes(&["", "abc"]),
            Some(FIXED + per_step(0) + per_step(3))
        );
        let shipped: u64 = SHIPPED_STEPS.iter().map(|s| per_step(s.len() as u64)).sum();
        assert_eq!(startup_working_bytes(&SHIPPED_STEPS), Some(FIXED + shipped));
        // Every term counts: one more byte of SQL costs exactly four.
        assert_eq!(
            startup_working_bytes(&["ab"]).unwrap() - startup_working_bytes(&["a"]).unwrap(),
            4
        );
    }

    #[test]
    fn checked_arithmetic_overflows_in_each_term() {
        // length + 256
        assert_eq!(working_bytes([u64::MAX - 255]), None);
        // (length + 256) * 4
        assert_eq!(working_bytes([u64::MAX / 4]), None);
        // the per-step overhead, added to a product that itself fits
        let product_fits = u64::MAX / 4 - 256;
        assert_eq!(working_bytes([product_fits]), None);
        // the running total: one such step fits, two do not
        let half = u64::MAX / 8;
        assert!(working_bytes([half]).is_some());
        assert_eq!(working_bytes([half, half]), None);
        // just inside the range stays exact
        assert_eq!(working_bytes([0, 0]), Some(FIXED + 2 * per_step(0)));
    }

    #[test]
    fn a_reservation_charges_the_orch_ledger_exactly_and_releases_on_drop() {
        let limit = MemoryLimit::DEFAULT;
        let budget = Budget::new(limit);
        let bytes = startup_working_bytes(&SHIPPED_STEPS).unwrap();
        let held = reserve_startup_working(&budget, &SHIPPED_STEPS).unwrap();
        assert_eq!(held.bytes(), bytes);
        assert_eq!(budget.remaining().unwrap(), limit.bytes() - bytes);
        drop(held);
        assert_eq!(budget.remaining().unwrap(), limit.bytes());
        assert!(budget.failure().is_none());
    }

    #[test]
    fn the_boundary_admits_the_charge_and_one_byte_less_room_refuses_it() {
        let bytes = startup_working_bytes(&SHIPPED_STEPS).unwrap();
        let limit: MemoryLimit = bytes.to_string().parse().unwrap();
        let exact = Budget::new(limit);
        assert!(reserve_startup_working(&exact, &SHIPPED_STEPS).is_ok());
        let short: MemoryLimit = (bytes - 1).to_string().parse().unwrap();
        let budget = Budget::new(short);
        let failure = reserve_startup_working(&budget, &SHIPPED_STEPS).unwrap_err();
        assert_eq!(
            failure,
            MemoryFailure {
                limit: bytes - 1,
                observed: Some(bytes),
                mechanism: Mechanism::Orch,
            }
        );
        assert_eq!(budget.failure(), Some(failure));
        assert_eq!(
            budget.remaining().unwrap(),
            bytes - 1,
            "a refusal holds nothing"
        );
    }

    #[test]
    fn an_overflow_is_recorded_without_a_byte_count_and_charges_nothing() {
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let failure = reserve_working(&budget, None).unwrap_err();
        assert_eq!(
            failure,
            MemoryFailure {
                limit: MemoryLimit::DEFAULT.bytes(),
                observed: None,
                mechanism: Mechanism::Orch,
            }
        );
        assert_eq!(budget.failure(), Some(failure));
        assert_eq!(budget.remaining().unwrap(), MemoryLimit::DEFAULT.bytes());
    }

    #[test]
    fn apply_migrations_holds_the_same_charge_before_any_destination_write() {
        use crate::sqlite::{SqliteMemory, open_connection_with_memory, test_data};
        let (_temp, data) = test_data();
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let mut conn = open_connection_with_memory(
            &data,
            ConnectionRole::Writer,
            Synchronous::Normal,
            &memory,
        )
        .unwrap();
        let bytes = startup_working_bytes(&SHIPPED_STEPS).unwrap();
        // Leave one byte less than the predicted charge.
        let filler = budget
            .reserve(Mechanism::Fixed, budget.remaining().unwrap() - (bytes - 1))
            .unwrap();
        let plenty = DiskSpace {
            available: 100 << 30,
            total: 200 << 30,
        };
        let error = apply_migrations(&data, &mut conn, &SHIPPED_STEPS, plenty).unwrap_err();
        match error {
            SqliteError::Memory(failure) => {
                assert_eq!(failure.mechanism, Mechanism::Orch);
                assert_eq!(failure.observed, Some(failure.limit + 1));
            }
            other => panic!("expected the startup charge to be refused, got {other:?}"),
        }
        assert!(!memory.destination_written());
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(version, 0, "nothing migrated");
        drop(filler);
        apply_migrations(&data, &mut conn, &SHIPPED_STEPS, plenty).unwrap();
        assert!(memory.destination_written());
    }
}
