//! The database half of `orch init`: who owns a destination, and its seed.
use super::cctg::NativeSql;
use super::{ConnectionRole, Result, SqliteError, Synchronous, migrations, open_connection};
use super::{agent_team_run, entity_router};
use crate::blob::DiskBlobStore;
use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use crate::data_dir::{DataDir, InitSettings};
use crate::template::default_prompt_template;
use nix::fcntl::AtFlags;
use nix::sys::stat::{SFlag, fstatat};
use orch_core::store::{ConfigEntry, Entity, TemplateEntry};
use rusqlite::{Connection, OpenFlags, OptionalExtension, config::DbConfig};
use std::fmt::Write;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// The daemon-wide row naming the project's canonical directory.
pub(crate) const PROJECT_DIRECTORY: &str = "project-directory";
const PREAPPROVAL: &str = "preapproval";

/// What a destination is claimed for.
pub(crate) struct Claim<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) project_dir: &'a str,
    pub(crate) name: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ownership {
    Owned(bool),
    Foreign(&'static str),
}

/// Read ownership and policy from a stopped database without recovery,
/// migration or checkpointing. The caller holds the data lock.
pub(crate) fn inspect(root: &ConfinedDir, database: &Path, claim: &Claim<'_>) -> Result<Ownership> {
    let Some(base) = size(root, "orch.db")? else {
        return Ok(Ownership::Foreign("it has no database"));
    };
    if let Some(journal) = root.open_file_if_present("orch.db-journal", FileAccess::Read)? {
        let mut header = [0];
        if (&journal).read(&mut header)? != 0 && header[0] != 0 {
            return Ok(Ownership::Foreign("it has an unfinished rollback journal"));
        }
    }
    if base == 0 {
        return Ok(Ownership::Foreign("it has an empty database"));
    }
    let logged = size(root, "orch.db-wal")?.is_some_and(|bytes| bytes > 0);
    // A stopped database is read as restore reads one: over a log with the
    // index in memory and no checkpoint at close, otherwise as an immutable
    // file. Neither makes or touches `-shm`.
    let connection = if logged {
        let connection = open_read(database, "vfs=unix-none")?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        let mode: String =
            connection
                .pragma_update_and_check(None, "locking_mode", "EXCLUSIVE", |row| row.get(0))?;
        if mode != "exclusive" {
            return Err(SqliteError::Setting {
                name: "locking_mode",
                expected: "exclusive".into(),
                actual: mode,
            });
        }
        connection
    } else {
        open_read(database, "immutable=1")?
    };
    connection.pragma_update(None, "temp_store", "MEMORY")?;
    classify(&connection, claim)
}

/// Seed an admitted fresh destination. The project, its directory, the
/// default template and the policy are one transaction.
pub(crate) fn seed(data: &DataDir, claim: &Claim<'_>, preapproval: bool) -> Result<()> {
    seed_with_settings(data, claim, preapproval, None)
}

pub(crate) fn seed_with_settings(
    data: &DataDir,
    claim: &Claim<'_>,
    preapproval: bool,
    settings: Option<(&InitSettings<'_>, orch_domain::WorkspaceMode)>,
) -> Result<()> {
    for name in ["orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        if data.root().has_entry(name.as_ref())? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "SQLite state appeared in the data directory during init",
            )
            .into());
        }
    }
    // The shared writer can reopen an existing database. Claim this name
    // exclusively before using it for a fresh seed.
    data.root().create_file("orch.db")?;
    let mut connection = open_connection(data, ConnectionRole::Writer, Synchronous::Full)?;
    migrations::migrate(data, &mut connection)?;
    let disk = DiskBlobStore::open(data.root()).map_err(SqliteError::EntityPublication)?;
    let now = jiff::Timestamp::now().as_millisecond();
    let transaction = connection.transaction()?;
    transaction.execute(
        "INSERT INTO projects(project_id,id,name,status,created_at,revision) \
         VALUES(?1,?1,?2,'active',?3,1)",
        (claim.project_id, claim.name, now),
    )?;
    transaction.execute(
        "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
        (PROJECT_DIRECTORY, claim.project_dir),
    )?;
    let mut rows = NativeSql::new(&transaction, &disk, claim.project_id, None, now);
    rows.create(Entity::Template(TemplateEntry {
        name: "default".into(),
        body: default_prompt_template(),
    }))?;
    #[cfg(test)]
    if SEED_FAULT.replace(false) {
        return Err(std::io::Error::other("synthetic policy fault").into());
    }
    rows.create(Entity::Config(ConfigEntry {
        key: PREAPPROVAL.into(),
        value: preapproval.to_string(),
    }))?;
    if let Some((settings, workspace_mode)) = settings {
        for (key, value) in [
            ("project.name", serde_json::json!(claim.name)),
            (
                "defaults.agent.adapter",
                serde_json::json!(settings.adapter),
            ),
            (
                "defaults.agent.prompt_mode",
                serde_json::json!(settings.prompt_mode),
            ),
            (
                "defaults.agent.workspace_mode",
                serde_json::json!(workspace_mode),
            ),
        ] {
            rows.create(Entity::Config(ConfigEntry {
                key: key.into(),
                value: value.to_string(),
            }))?;
        }
        let mut agents = agent_team_run::NativeSql::new(&transaction, &disk, claim.project_id, now);
        for agent in orch_domain::default_agents(settings.adapter) {
            agents
                .create(Entity::Agent(Box::new(agent)))
                .map_err(entity_router::native)?;
        }
        agents.ensure_committable().map_err(entity_router::native)?;
    }
    rows.ensure_committable()?;
    transaction.commit()?;
    Ok(())
}

#[cfg(test)]
thread_local!(static SEED_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

fn classify(connection: &Connection, claim: &Claim<'_>) -> Result<Ownership> {
    let version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version > migrations::SCHEMA_VERSION as i64 {
        return Ok(Ownership::Foreign("it has a newer schema"));
    }
    if version <= 0 {
        return Ok(Ownership::Foreign("it is not an orch database"));
    }

    let mut owners = connection.prepare("SELECT project_id,id FROM projects LIMIT 2")?;
    let mut owners = owners.query([])?;
    let Some(owner) = owners.next()? else {
        return Ok(Ownership::Foreign("its database has no project"));
    };
    if owner.get::<_, String>(0)? != claim.project_id
        || owner.get::<_, String>(1)? != claim.project_id
        || owners.next()?.is_some()
    {
        return Ok(Ownership::Foreign("it holds another project"));
    }
    let recorded: Option<String> = connection
        .query_row(
            "SELECT value FROM daemon_config WHERE key=?1",
            [PROJECT_DIRECTORY],
            |row| row.get(0),
        )
        .optional()?;
    if recorded.as_deref() != Some(claim.project_dir) {
        return Ok(Ownership::Foreign("it records another project directory"));
    }
    let policy: Option<String> = connection
        .query_row(
            "SELECT value FROM project_config WHERE project_id=?1 AND key=?2",
            [claim.project_id, PREAPPROVAL],
            |row| row.get(0),
        )
        .optional()?;
    // No row means off, as the engine reads it.
    Ok(match policy.as_deref() {
        Some("true") => Ownership::Owned(true),
        Some("false") | None => Ownership::Owned(false),
        Some(_) => Ownership::Foreign("its preapproval policy is not readable"),
    })
}

/// The size of the regular file under `name`, or `None` when nothing has it.
/// Never opened: closing a second descriptor would drop SQLite's locks.
fn size(root: &ConfinedDir, name: &str) -> Result<Option<i64>> {
    match fstatat(root, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) if SFlag::from_bits_truncate(found.st_mode) == SFlag::S_IFREG => {
            Ok(Some(found.st_size))
        }
        Ok(_) => Err(ConfinedError::WrongType(name.into()).into()),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

fn open_read(database: &Path, options: &str) -> Result<Connection> {
    let mut uri = String::from("file:");
    for &byte in database.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(uri, "%{byte:02X}");
        }
    }
    uri.push('?');
    uri.push_str(options);
    Ok(Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?)
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
