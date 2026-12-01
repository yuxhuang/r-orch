//! Numbered forward-only migrations, applied one transaction at a time.
use super::{ConnectionHandle, ConnectionRole, Result, SqliteError, Synchronous};
use crate::data_dir::DataDir;
use crate::data_dir::confined::{ConfinedDir, FileAccess};
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use rusqlite_migration::{M, Migrations};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::time::{Duration, Instant};

mod retry_occurrences;

pub const SCHEMA_VERSION: usize = 9;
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

pub fn migrate(data: &DataDir, conn: &mut ConnectionHandle<'_>) -> Result<()> {
    conn.ensure_directory(data)?;
    apply_migrations(
        data,
        conn,
        &[
            INITIAL_SCHEMA,
            ATTENTION_FACTS,
            TASK_FORMAT,
            AGENT_TEAM_RUN,
            CONTEXT_CONFIG_TEMPLATE_GOAL,
            MESSAGE_FORMAT,
            RETRY_OCCURRENCES,
            RESTART_SESSIONS,
            PEER_RESERVATIONS,
        ],
        DiskSpace::read(data)?,
    )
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
    let conn = conn.for_migration();
    let version = conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))? as usize;
    if version > steps.len() {
        return Err(SqliteError::NewerSchema {
            database: version,
            binary: steps.len(),
        });
    }
    if version > 0 {
        let versions: Vec<i64> = conn
            .prepare("SELECT version FROM schema_migrations ORDER BY version")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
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
    let holds_project = version > 0
        && conn.query_row::<i64, _, _>("SELECT count(*) FROM projects", [], |r| r.get(0))? > 0;
    if holds_project {
        let pages = u64::from(conn.pragma_query_value(None, "page_count", |r| r.get::<_, u32>(0))?);
        let page_size =
            u64::from(conn.pragma_query_value(None, "page_size", |r| r.get::<_, u32>(0))?);
        let required = (5 * 1024 * 1024 * 1024)
            .max(space.total / 20)
            .saturating_add(pages.saturating_mul(page_size));
        if space.available < required {
            return Err(SqliteError::DiskFloor {
                available: space.available,
                required,
            });
        }
        checked_copy(data, conn, version)?;
    }
    let scripts: Vec<String> = steps.iter().enumerate().map(|(i, sql)| format!("{sql};\nINSERT INTO schema_migrations(version, applied_at) VALUES({}, CAST(unixepoch('subsec') * 1000 AS INTEGER));", i+1)).collect();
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
                        Ok(())
                    })
                } else if *step == AGENT_TEAM_RUN {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_entities(tx)?;
                        tx.execute_batch(&sql)?;
                        Ok(())
                    })
                } else if *step == CONTEXT_CONFIG_TEMPLATE_GOAL {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_settings(tx)?;
                        tx.execute_batch(&sql)?;
                        Ok(())
                    })
                } else if *step == MESSAGE_FORMAT {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        refuse_lossy_messages(tx)?;
                        apply_message_format(tx, &sql)
                    })
                } else if *step == RETRY_OCCURRENCES {
                    let sql = sql.clone();
                    M::up_with_hook("", move |tx: &rusqlite::Transaction<'_>| {
                        retry_occurrences::apply(tx, &sql)
                    })
                } else {
                    M::up(sql)
                }
            })
            .collect(),
    );
    for target in version + 1..=steps.len() {
        migrations
            .to_version(conn, target)
            .map_err(|e| SqliteError::Migration(e.to_string()))?;
    }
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

fn checked_copy(data: &DataDir, source: &Connection, version: usize) -> Result<()> {
    let (name, dir, path) = data
        .create_migration_backup(version)
        .map_err(|e| SqliteError::Backup(e.to_string()))?;
    let copy = || -> Result<()> {
        let mut dest = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        super::connection::configure(&mut dest, ConnectionRole::Writer, Synchronous::Full)?;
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
        let checks: Vec<String> = dest
            .prepare("PRAGMA integrity_check")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        if checks != ["ok"] {
            return Err(SqliteError::Backup(format!("integrity_check: {checks:?}")));
        }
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

fn retain_two(data: &DataDir) -> Result<()> {
    let backups = data.root().open_dir("backups")?;
    let mut copies = Vec::new();
    for name in backups.list()? {
        let Some(text) = name.to_str() else { continue };
        let Some(rest) = text.strip_prefix("pre-migration-v") else {
            continue;
        };
        let Some((version, at)) = rest.split_once('-') else {
            continue;
        };
        if version.parse::<usize>().is_err() {
            continue;
        }
        let Ok(at) = at.parse::<u128>() else { continue };
        let dir = match backups.open_dir(&name) {
            Ok(dir) => dir,
            Err(_) => continue,
        };
        // A crash may leave a partial copy. Preserve it for inspection and do
        // not let it displace a completed copy in the retention count.
        if dir.list()?
            != [
                std::ffi::OsString::from("manifest.json"),
                std::ffi::OsString::from("orch.db"),
            ]
        {
            continue;
        }
        copies.push((at, name));
    }
    copies.sort_by_key(|r| r.0);
    let remove = copies.len().saturating_sub(2);
    for (_, name) in copies.into_iter().take(remove) {
        let dir = backups.open_dir(&name)?;
        let names = dir.list()?;
        if names
            != [
                std::ffi::OsString::from("manifest.json"),
                std::ffi::OsString::from("orch.db"),
            ]
        {
            return Err(SqliteError::Backup(
                "unexpected entry in old migration copy".into(),
            ));
        }
        dir.remove_file("orch.db")?;
        dir.remove_file("manifest.json")?;
        backups.remove_dir(name)?;
    }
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

    fn plenty() -> DiskSpace {
        DiskSpace {
            available: 100 * 1024 * 1024 * 1024,
            total: 200 * 1024 * 1024 * 1024,
        }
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
