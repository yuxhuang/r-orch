//! Switched-off T23 backup copy. The manifest entries are kept in memory.
use super::{ConnectionRole, DeletionExclusion, Result, SqliteError, Synchronous, open_connection};
use crate::{
    blob::{BlobHash, MAX_BLOB_BYTES},
    data_dir::{
        DataDir,
        confined::{ConfinedDir, FileAccess},
    },
};
use jiff::Timestamp;
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    time::{Duration, Instant},
};

// Keep the inventory tied to the schema whose references it checks.
const SUPPORTED_SCHEMA: u32 = 11;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct BackupFile {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug)]
pub(super) struct BackupCopy {
    pub directory: String,
    pub schema_version: u32,
    pub files: Vec<BackupFile>,
}

/// Call with the daemon's shared deletion exclusion and the generation of its
/// locked data directory. Publishers must sync immutable objects before their
/// rows commit. Every unlink must respect the exclusion from before the read
/// snapshot until the copy finishes, including deferred deletion intents.
/// Daemon operations must also keep the private root and backup hierarchy
/// stable, which SQLite's fixed-name open and attempt cleanup rely on.
/// Repositories must be empty in 1.1. A caller can use the returned entries to
/// write a manifest once its full-backup format is admitted.
pub(super) fn copy(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    generation: u64,
) -> Result<BackupCopy> {
    copy_at(
        data,
        exclusion,
        generation,
        Timestamp::now(),
        #[cfg(test)]
        |_| {},
    )
}

fn copy_at(
    data: &DataDir,
    exclusion: &DeletionExclusion,
    generation: u64,
    at: Timestamp,
    #[cfg(test)] after_first_step: impl FnOnce(&StepResult),
) -> Result<BackupCopy> {
    let _hold = exclusion.hold();
    let mut source = open_connection(data, ConnectionRole::Reader, Synchronous::Normal)?;
    if !data.root().open_dir("repos")?.list()?.is_empty() {
        return Err(refused("expected empty 1.1 repositories"));
    }

    let name = format!("{}-g{generation}", at.strftime("%Y%m%dT%H%M%S%.9fZ"));
    let backups = data.root().open_dir("backups")?;
    let dir = backups.create_dir(&name)?;
    let result = (|| -> Result<BackupCopy> {
        dir.create_file("orch.db")?;
        // As in the migration backup, SQLite opens the fixed, precreated file
        // itself. All other access uses the held directory descriptors.
        let path = data
            .database_path()
            .with_file_name("backups")
            .join(&name)
            .join("orch.db");
        let mut dest = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        {
            let snapshot = source.transaction()?;
            // BEGIN is deferred. Read before stepping the backup so later WAL
            // commits do not restart the copy or change the point it captures.
            snapshot.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
            let backup = Backup::new(&snapshot, &mut dest)?;
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut step = backup.step(128)?;
            #[cfg(test)]
            after_first_step(&step);
            loop {
                match step {
                    StepResult::Done => break,
                    StepResult::More => (),
                    StepResult::Busy | StepResult::Locked if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    StepResult::Busy | StepResult::Locked => {
                        return Err(refused("online copy stayed busy for 5 seconds"));
                    }
                    _ => return Err(refused("unknown online copy result")),
                }
                step = backup.step(128)?;
            }
        }
        let journal: String = dest.query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))?;
        if journal != "delete" {
            return Err(refused("copy requires a standalone database"));
        }
        let schema_version = dest.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if schema_version != SUPPORTED_SCHEMA {
            return Err(refused("copy has an unsupported schema"));
        }
        let mut check = dest.prepare("PRAGMA quick_check")?;
        let mut rows = check.query([])?;
        if !rows
            .next()?
            .is_some_and(|r| r.get_ref(0).ok() == Some(rusqlite::types::ValueRef::Text(b"ok")))
            || rows.next()?.is_some()
        {
            return Err(refused("SQLite copy failed quick_check"));
        }
        drop(rows);
        drop(check);

        let mut files = copy_blobs(&dest, data.root(), &dir)?;
        dest.close().map_err(|(_, error)| error)?;
        let repos = dir.create_dir("repos")?;
        repos.sync()?;

        if dir.list()? != ["blobs", "orch.db", "repos"].map(std::ffi::OsString::from) {
            return Err(refused("unexpected entry beside SQLite copy"));
        }
        let mut database = dir.open_file("orch.db", FileAccess::Untrusted)?;
        database.sync_all()?;
        let (size, hash) = transfer(&mut database, &mut io::sink())?;
        files.push(BackupFile {
            name: "orch.db".into(),
            size,
            sha256: hash.to_string(),
        });
        dir.sync()?;
        backups.sync()?;
        Ok(BackupCopy {
            directory: name.clone(),
            schema_version,
            files,
        })
    })();
    if let Err(operation) = result {
        let cleanup = || {
            backups.check_child_dir(&name, &dir)?;
            dir.remove_contents()?;
            backups.remove_empty_child(&name, &dir)?;
            backups.sync()
        };
        if let Err(cleanup) = cleanup() {
            return Err(refused(format!(
                "{operation}; cleanup of {name} failed: {cleanup}"
            )));
        }
        return Err(operation);
    }
    result
}

/// The snapshot keeps its whole blob table, including registrations awaiting
/// sweep. Check that physical references also have matching project rows.
/// Projection hashes (such as a run's whole prompt hash) are not objects.
fn check_blob_references(db: &Connection) -> Result<()> {
    let dangling: bool = db.query_row(
        "SELECT EXISTS (
           SELECT 1 FROM task_blob_refs r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256,b.size)=(r.project_id,r.sha256,r.size))
           UNION ALL
           SELECT 1 FROM entity_blob_refs r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256,b.size)=(r.project_id,r.sha256,r.size))
           UNION ALL
           SELECT 1 FROM retry_blob_refs r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256,b.size)=(r.project_id,r.sha256,r.size))
           UNION ALL
           SELECT 1 FROM task_attachments r WHERE NOT EXISTS (
             SELECT 1 FROM blobs b WHERE (b.project_id,b.sha256)=(r.project_id,r.sha256))
           UNION ALL
           SELECT 1 FROM run_events r WHERE CASE WHEN substr(ltrim(r.payload,char(9,10,13,32)),1,1)='[' THEN
             NOT (json_array_length(r.payload)=2 AND json_extract(r.payload,'$[0]') IS 'orch.event.blob.v1'
               AND EXISTS (SELECT 1 FROM blobs b WHERE b.project_id=r.project_id
                 AND b.sha256=json_extract(r.payload,'$[1]')))
             ELSE 0 END
         )",
        [],
        |row| row.get(0),
    )?;
    if dangling {
        return Err(refused("blob reference has no matching registration"));
    }
    Ok(())
}

fn copy_blobs(
    db: &Connection,
    source: &ConfinedDir,
    dest: &ConfinedDir,
) -> Result<Vec<BackupFile>> {
    check_blob_references(db)?;
    let source = source.open_dir("blobs")?.open_dir("sha256")?;
    let dest = dest.create_dir("blobs")?.create_dir("sha256")?;
    let mut statement = db.prepare(
        "SELECT sha256, min(size), max(size), min(storage_location)='disk' AND max(storage_location)='disk'
         FROM blobs GROUP BY sha256 ORDER BY sha256 COLLATE BINARY",
    )?;
    let mut rows = statement.query([])?;
    let mut files = Vec::new();
    while let Some(row) = rows.next()? {
        let hash: BlobHash = row
            .get::<_, String>(0)?
            .parse()
            .map_err(|_| refused("invalid hash in blob registration"))?;
        let size: i64 = row.get(1)?;
        if !(0..=MAX_BLOB_BYTES as i64).contains(&size)
            || row.get::<_, i64>(2)? != size
            || !row.get::<_, bool>(3)?
        {
            return Err(refused("invalid or inconsistent blob registration"));
        }
        let size = size as u64;
        let name = hash.to_string();
        let (ab, cd) = (&name[..2], &name[2..4]);
        let input = source
            .open_dir(ab)?
            .open_dir(cd)?
            .open_file(&name, FileAccess::Read)?;
        let shard = dest.ensure_dir(ab)?.ensure_dir(cd)?;
        let mut output = shard.create_file(&name)?;
        let (seen, copied_hash) = transfer(&mut input.take(size + 1), &mut output)?;
        if seen != size || copied_hash != hash {
            return Err(refused(format!(
                "blob {hash} disagrees with its registration"
            )));
        }
        output.sync_all()?;
        shard.sync()?;
        files.push(BackupFile {
            name: format!("blobs/sha256/{ab}/{cd}/{name}"),
            size,
            sha256: name,
        });
    }
    Ok(files)
}

fn refused(message: impl Into<String>) -> SqliteError {
    io::Error::other(message.into()).into()
}

fn transfer(input: &mut impl Read, output: &mut impl Write) -> io::Result<(u64, BlobHash)> {
    let mut window = [0; 64 * 1024];
    let mut digest = Sha256::new();
    let mut size = 0;
    loop {
        let n = match input.read(&mut window) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            return Ok((size, BlobHash::from_digest(digest.finalize().into())));
        }
        output.write_all(&window[..n])?;
        digest.update(&window[..n]);
        size += n as u64;
    }
}

#[cfg(test)]
mod tests;
