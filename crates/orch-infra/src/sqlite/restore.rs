//! Switched-off T23 restore staging: R138 step 2. Nothing calls this.
//!
//! The whole restored state is built below `restore-staging-<random>/` in the
//! data directory, and the empty directory for the replaced state is made. No
//! marker is written, nothing is moved and no database at a live name is opened.
//! A failure leaves what was built: R138 has the next command or start remove it
//! unread, and that is not built.
use super::{
    FailureState, Result, SqliteError,
    entity_router::{EntityWrite, Family, Payload},
    migrations::SCHEMA_VERSION,
};
use crate::{
    blob::{BlobHash, DiskBlobStore},
    data_dir::{
        DataDir,
        backup::restore::{self, Entry, Kind},
        confined::{ConfinedDir, ConfinedError, FileAccess},
    },
};
use jiff::Timestamp;
use orch_core::{
    clock::iso_from_epoch_ms,
    store::{Caller, Entity, Principal, leases::Lease},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params, types::ValueRef};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    io::{self, Write},
    path::Path,
    time::Duration,
};

/// What restore step 1 established. Staging takes it as given, apart from the
/// backup's files, which it checks again, and writes nothing unless all holds.
pub(crate) struct Preconditions<'a> {
    /// R76: the backup, and what its manifest says it holds.
    pub backup: &'a ConfinedDir,
    pub kind: Kind,
    pub schema_version: u32,
    pub files: &'a [Entry<'a>],
    /// R117: no two task ids of one fold key, the index that keeps them so, and
    /// no workspace a task may not own; the adopted ones listed and disclosed.
    pub task_ids_and_workspaces_checked: bool,
    /// R100: no process that either state records is alive.
    pub no_recorded_process_alive: bool,
    /// R78, R133 and D-1: disclosed and confirmed.
    pub confirmed: bool,
    /// B11: the backup's size fits above the disk floor.
    pub space_checked: bool,
    /// R77.
    pub generations: Generations,
    /// Neither the `daemon_config` key of the generation nor the bytes of the
    /// `generation` file are agreed, so the caller says how one is stored.
    pub record_generation: fn(u64) -> GenerationRecord,
}

/// R77: the highest generation each record holds, 0 where it holds none.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Generations {
    pub replaced_file: u64,
    pub replaced_database: u64,
    pub backup: u64,
}

impl Generations {
    fn next(self) -> Result<u64> {
        self.replaced_file
            .max(self.replaced_database)
            .max(self.backup)
            .checked_add(1)
            .ok_or_else(|| refused("no generation is left above the highest recorded"))
    }
}

/// One generation as it is stored.
pub(crate) struct GenerationRecord {
    pub key: &'static str,
    pub value: String,
    pub file: Vec<u8>,
}

/// What a marker (R138 step 3) and the restore's report need from staging.
#[derive(Debug)]
pub(crate) struct Staged {
    /// The scratch directory's name in the data directory.
    pub directory: String,
    /// The empty directory's name below `backups/`.
    pub pre_restore: String,
    pub generation: u64,
    pub lineage: String,
    pub database_sha256: String,
    /// Each ended lease with its project.
    pub ended: Vec<(String, Lease)>,
}

/// The points at which a test changes or fails the staging.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Point {
    Verified,
    Stamped,
    Hashed,
    ReadBack,
    Sync,
    PreRestoreSync,
}

/// The caller holds `data` under the restore lock from step 1 on.
pub(crate) fn stage(data: &DataDir, pre: &Preconditions<'_>, now_ms: i64) -> Result<Staged> {
    const HEX: [char; 16] = [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
    ];
    stage_at(
        data,
        pre,
        now_ms,
        format!("restore-staging-{}", nanoid::nanoid!(32, &HEX)),
        #[cfg(test)]
        &mut |_, _| Ok(()),
    )
}

fn stage_at(
    data: &DataDir,
    pre: &Preconditions<'_>,
    now_ms: i64,
    directory: String,
    #[cfg(test)] probe: &mut dyn FnMut(Point, &Path) -> io::Result<()>,
) -> Result<Staged> {
    if !(pre.task_ids_and_workspaces_checked
        && pre.no_recorded_process_alive
        && pre.confirmed
        && pre.space_checked)
    {
        return Err(refused("a check of restore step 1 is not established"));
    }
    let generation = pre.generations.next()?;
    let record = (pre.record_generation)(generation);
    // Ending a lease reads and writes entities, which only the current schema
    // allows. Which older copy a binary may restore is not specified.
    if pre.schema_version as usize != SCHEMA_VERSION {
        return Err(refused(
            "only a backup at this binary's schema can be staged",
        ));
    }
    let at = Timestamp::from_millisecond(now_ms).map_err(|e| refused(e.to_string()))?;
    let pre_restore = format!("pre-restore-{}", at.strftime("%Y%m%dT%H%M%S%.9fZ"));
    restore::verify(pre.backup, pre.kind, pre.schema_version, pre.files)
        .map_err(|e| refused(e.to_string()))?;

    let root = data.root();
    let staging = root.create_dir(&directory)?;
    let path = data.database_path().with_file_name(&directory);
    #[cfg(test)]
    probe(Point::Verified, &path)?;
    restore::copy_into(pre.backup, pre.kind, pre.files, &staging)
        .map_err(|e| refused(e.to_string()))?;

    let full = pre.kind == Kind::Full;
    // A database-only restore keeps the live blobs, which its entities name.
    let blobs = DiskBlobStore::open(if full { &staging } else { root })
        .map_err(|e| refused(e.to_string()))?;
    let database = path.join("orch.db");
    root.check_child_dir(&directory, &staging)?;
    let (lineage, ended) = stamp(
        &database,
        &blobs,
        &record,
        now_ms,
        full.then_some(pre.files),
    )?;
    #[cfg(test)]
    probe(Point::Stamped, &path)?;

    // SQLite has closed the database. Read it back between two equal hashes,
    // with nothing but staged members beside it both times.
    let members: &[&str] = if full {
        &["blobs", "orch.db", "repos"]
    } else {
        &["orch.db"]
    };
    let seal = || -> Result<String> {
        root.check_child_dir(&directory, &staging)?;
        if staging.list()? != members.iter().map(OsString::from).collect::<Vec<_>>() {
            return Err(refused("an entry that is not a staged member is left"));
        }
        hash_database(&staging)
    };
    let database_sha256 = seal()?;
    #[cfg(test)]
    probe(Point::Hashed, &path)?;
    read_back(&database, &lineage, &record)?;
    #[cfg(test)]
    probe(Point::ReadBack, &path)?;
    if seal()? != database_sha256 {
        return Err(refused("the staged database changed between its hashes"));
    }

    let mut file = staging.create_file("generation")?;
    file.write_all(&record.file)?;
    file.sync_all()?;
    staging.create_dir("spool")?;
    #[cfg(test)]
    probe(Point::Sync, &path)?;
    sync_tree(&staging)?;
    root.sync()?;

    let backups = root.ensure_dir("backups")?;
    // Exclusive creation, so it is empty.
    let replaced = backups.create_dir(&pre_restore)?;
    #[cfg(test)]
    probe(Point::PreRestoreSync, &path)?;
    replaced.sync()?;
    backups.sync()?;
    root.sync()?;
    Ok(Staged {
        directory,
        pre_restore,
        generation,
        lineage,
        database_sha256,
        ended,
    })
}

/// In one transaction: every lease ended and its run closed, a new lineage and
/// the new generation. Then the checks, and a close that leaves no log.
fn stamp(
    database: &Path,
    blobs: &DiskBlobStore,
    record: &GenerationRecord,
    now_ms: i64,
    full: Option<&[Entry<'_>]>,
) -> Result<(String, Vec<(String, Lease)>)> {
    let mut conn = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    conn.busy_timeout(Duration::from_secs(5))?;
    // A rollback journal, gone at commit: a copy made in WAL mode leaves WAL here.
    let journal: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
    if journal != "delete" {
        return Err(refused("the staged database kept its log"));
    }
    conn.pragma_update(None, "synchronous", 2)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // Before the lineage changes, so an error leaves the copy as it was.
    let ended = end_leases(&tx, blobs, now_ms)?;
    let lineage: String = tx.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
    let replaced = tx.execute(
        "UPDATE daemon_config SET value=?1, revision=revision+1 WHERE key='lineage'",
        [&lineage],
    )?;
    if replaced != 1 {
        return Err(refused("the backup's database holds no lineage"));
    }
    tx.execute(
        "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value, revision=revision+1",
        params![record.key, record.value],
    )?;
    tx.commit()?;
    check(&conn, full)?;
    conn.close().map_err(|(_, error)| error)?;
    Ok((lineage, ended))
}

fn end_leases(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    now_ms: i64,
) -> Result<Vec<(String, Lease)>> {
    let projects = tx
        .prepare("SELECT DISTINCT project_id FROM leases ORDER BY project_id")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let finished_at = iso_from_epoch_ms(now_ms);
    let mut ended = Vec::new();
    for project in projects {
        let caller = Caller {
            project,
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        let mut router = EntityWrite::new(tx, &caller, blobs, FailureState::new(), now_ms);
        for lease in router.list_leases()? {
            close_run(&mut router, &lease, &finished_at)?;
            // Not `release_lease`: a lease of another lineage ends too.
            tx.execute(
                "DELETE FROM leases WHERE project_id=?1 AND task_id=?2",
                params![caller.project, lease.task],
            )?;
            ended.push((caller.project.clone(), lease));
        }
        router.ensure_committable()?;
    }
    Ok(ended)
}

/// R100: close the run of one lease as R41 closes a run whose process is gone.
/// The engine's `close_unit` makes the same judgement and cannot be called from
/// this crate, so a change to either is owed to both.
fn close_run(router: &mut EntityWrite<'_, '_>, lease: &Lease, at: &str) -> Result<()> {
    let Some(row) = router.get(Family::Run, &lease.run)? else {
        return Ok(());
    };
    let Entity::Run(mut run) = row.entity else {
        return Err(refused("a lease names something that is not a run"));
    };
    if !matches!(run.status, RunStatus::Preparing | RunStatus::Running) {
        return Ok(());
    }
    // The task and agent are written only when this run still owns them.
    if run.task_id == lease.task
        && run.agent_id == lease.agent
        && let Some(task_row) = router.get(Family::Task, &run.task_id)?
        && let Some(agent_row) = router.get(Family::Agent, &run.agent_id)?
    {
        let (Entity::Task(mut task), Entity::Agent(mut agent)) =
            (task_row.entity, agent_row.entity)
        else {
            return Err(refused("a run names something that is no task or agent"));
        };
        let newer = router.get_agent_lease(&lease.agent)?.is_some_and(|held| {
            (held.run, held.lineage, held.epoch)
                != (lease.run.clone(), lease.lineage.clone(), lease.epoch)
        });
        if task.status == TaskStatus::InProgress
            && task.assignee.as_deref() == Some(&lease.agent)
            && agent.current_task.as_deref() == Some(&lease.task)
            && !newer
        {
            task.status = TaskStatus::Cancelled;
            task.updated_at = at.to_owned();
            agent.status = AgentStatus::Idle;
            agent.current_task = None;
            router.update(Payload::Task(task), task_row.revision)?;
            router.delete_retry(&lease.task)?;
            router.update(Payload::Agent(agent), agent_row.revision)?;
        }
    }
    run.status = RunStatus::Cancelled;
    run.finished_at = Some(at.to_owned());
    run.error = Some("supervised process ended; finish requires recovery".into());
    run.error_kind = None;
    router.update(Payload::Run(run), row.revision)?;
    Ok(())
}

/// `quick_check`, `foreign_key_check` and, for a full backup, that the copied
/// blobs are the registered ones and every reference has a registration.
fn check(conn: &Connection, full: Option<&[Entry<'_>]>) -> Result<()> {
    let mut statement = conn.prepare("PRAGMA quick_check")?;
    let mut rows = statement.query([])?;
    if !rows
        .next()?
        .is_some_and(|r| r.get_ref(0).ok() == Some(ValueRef::Text(b"ok")))
        || rows.next()?.is_some()
    {
        return Err(refused("the staged database fails quick_check"));
    }
    if conn.prepare("PRAGMA foreign_key_check")?.exists([])? {
        return Err(refused("the staged database fails foreign_key_check"));
    }
    let Some(files) = full else {
        return Ok(());
    };
    let copied = files
        .iter()
        .filter(|file| file.name != "orch.db")
        .map(|file| (file.sha256.to_owned(), i64::try_from(file.size).ok()))
        .collect::<BTreeSet<_>>();
    let registered = conn
        .prepare("SELECT sha256, size FROM blobs")?
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, Some(r.get::<_, i64>(1)?)))
        })?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    if copied != registered {
        return Err(refused("the copied blobs are not the registered ones"));
    }
    // The same references as the backup's own check in `sqlite/backup.rs`.
    let dangling: bool = conn.query_row(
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
        |r| r.get(0),
    )?;
    if dangling {
        return Err(refused("a blob reference has no registration"));
    }
    Ok(())
}

/// Open the closed file once more and hold it to what was written.
fn read_back(database: &Path, lineage: &str, record: &GenerationRecord) -> Result<()> {
    let conn = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let found: (String, String, i64) = conn.query_row(
        "SELECT (SELECT value FROM daemon_config WHERE key='lineage'),
                (SELECT value FROM daemon_config WHERE key=?1),
                (SELECT count(*) FROM leases)",
        [record.key],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    conn.close().map_err(|(_, error)| error)?;
    if found != (lineage.to_owned(), record.value.clone(), 0) {
        return Err(refused(
            "the staged database does not hold what was written",
        ));
    }
    Ok(())
}

fn hash_database(staging: &ConfinedDir) -> Result<String> {
    let mut file = staging.open_file("orch.db", FileAccess::Untrusted)?;
    let mut digest = Sha256::new();
    io::copy(&mut file, &mut digest)?;
    Ok(BlobHash::from_digest(digest.finalize().into()).to_string())
}

/// Sync every file and directory below and including `dir`. The tree is the
/// staged layout, a few levels deep.
fn sync_tree(dir: &ConfinedDir) -> Result<()> {
    for name in dir.list()? {
        match dir.open_dir(&name) {
            Ok(child) => sync_tree(&child)?,
            Err(ConfinedError::WrongType(_)) => {
                dir.open_file(&name, FileAccess::Untrusted)?.sync_all()?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(dir.sync()?)
}

fn refused(message: impl Into<String>) -> SqliteError {
    io::Error::other(format!("restore staging refused: {}", message.into())).into()
}

#[cfg(test)]
mod tests;
