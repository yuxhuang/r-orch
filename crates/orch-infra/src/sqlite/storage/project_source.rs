//! The canonical project directory seeded by SQLite init (R34).
use super::daemon::Evidence;
use super::import_batch::progress_bounds;
use super::*;
use crate::data_dir::{
    ImportGuard,
    confined::{ConfinedDir, ConfinedError, FileAccess},
};
use crate::import::completion::ImportComplete;
use crate::sqlite::init::PROJECT_DIRECTORY;
use nix::fcntl::AtFlags;
use nix::sys::stat::{SFlag, fstat, fstatat};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use std::fmt::Write as _;
use std::io::Read as _;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Component, Path, PathBuf};

// Linux leaves one byte for the NUL terminator in a 4 KiB path argument.
const PATH_BYTES: usize = 4095;

#[derive(PartialEq, Eq)]
struct Directory {
    path: String,
    revision: i64,
}

/// How the database stands to the project a start selected, read before
/// writable open, migration or recovery so a refusal leaves the database and
/// backup inventory unchanged and names what the owner has to do.
#[derive(Debug, PartialEq, Eq)]
pub enum StartBinding {
    /// Neither an unfinished import of this project nor another project's
    /// identity is recorded, and this project is bound in the database.
    Admitted,
    /// This project's import has written its barrier and not completed.
    UnfinishedImport,
    /// The database is recorded for another project.
    OtherProject { database: String },
    /// No `orch.db` exists in the data directory.
    AbsentDatabase,
    /// `orch.db` exists but holds no initialized binding for this project.
    Uninitialized,
}

impl SqliteStorage {
    /// Inspect how a stopped, locked data directory stands to `caller.project`
    /// through bounded read-only access BEFORE database creation, backup,
    /// writable open or migration. Writes nothing and creates no files.
    pub fn inspect_start_binding(data: &DataDir, caller: &Caller) -> store::Result<StartBinding> {
        super::outbound::owner(caller)?;
        data.check_identity()
            .map_err(|error| backend(&error.to_string()))?;
        port(inspect_start_binding_in(
            data.root(),
            &data.database_path(),
            &caller.project,
        ))
    }

    /// Check whether an existing, caller-authorized destination held under a
    /// read-only [`ImportGuard`] carries an unfinished import barrier whose
    /// recorded source matches `project_root`. Creates and modifies nothing.
    pub fn has_unfinished_import_for_source(
        _guard: &ImportGuard,
        destination: &Path,
        caller: &Caller,
        project_root: &Path,
    ) -> store::Result<bool> {
        super::outbound::owner(caller)?;
        if !destination.is_absolute() || !project_root.is_absolute() {
            return Err(StoreError::Unrepresentable);
        }
        port(inspect_unfinished_import_for_source(
            destination,
            &caller.project,
            project_root,
        ))
    }

    /// Read how the database stands to `caller.project` on one snapshot. The
    /// project's own unfinished import is reported first, since it is the one
    /// the owner can finish; then a single other project, by its recorded
    /// identity or its import barrier. Reads no task and writes nothing.
    pub async fn start_binding(&self, caller: Caller) -> store::Result<StartBinding> {
        super::outbound::owner(&caller)?;
        let project = caller.project.clone();
        self.snapshot(caller)
            .await?
            .call(move |view| binding(view.tx, &project))
            .await
    }

    /// Seed an isolated relocation fixture through the same transaction as init.
    #[cfg(feature = "test-support")]
    pub fn seed_relocation_fixture(data: &DataDir, project: &str, directory: &Path) -> Result<()> {
        let directory = path_text(directory)
            .ok_or_else(|| SqliteError::Unrepresentable("invalid fixture directory".into()))?;
        crate::sqlite::init::seed(
            data,
            &crate::sqlite::init::Claim {
                project_id: project,
                project_dir: directory,
                name: project,
            },
            false,
        )
    }

    /// Read the path and revision for the local owner of a single-project database.
    /// An absent or damaged record refuses relocation.
    pub async fn recorded_project_directory(
        &self,
        caller: Caller,
    ) -> store::Result<(PathBuf, i64)> {
        super::outbound::owner(&caller)?;
        let project = caller.project.clone();
        self.snapshot(caller)
            .await?
            .call(move |view| {
                let row = read(view.tx, &project)?;
                Ok((PathBuf::from(row.path), row.revision))
            })
            .await
    }

    /// Record a move already confirmed by the daemon under its project and data
    /// ownership locks. `recorded` and `revision` must come from the same read.
    /// Only that precise predecessor can be replaced. A fresh read at the new
    /// path needs no second write.
    pub async fn record_project_move(
        &self,
        caller: Caller,
        recorded: &Path,
        revision: i64,
        current: &Path,
    ) -> store::Result<()> {
        super::outbound::owner(&caller)?;
        let recorded = path_text(recorded).ok_or(StoreError::Unrepresentable)?;
        let current = path_text(current).ok_or(StoreError::Unrepresentable)?;
        if revision < 1 || recorded == current {
            return Err(StoreError::Unrepresentable);
        }
        let next = revision
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)?;
        let change = Arc::new(Move {
            project: caller.project.clone(),
            before: Directory {
                path: recorded.into(),
                revision,
            },
            after: Directory {
                path: current.into(),
                revision: next,
            },
        });
        let write = change.clone();
        let (result, _) = self
            .daemon_write(
                caller,
                store::Lane::Maintenance,
                Box::new(move |unit| {
                    port(unit.ensure_committable())?;
                    unit.observed(write.apply(unit.tx))
                }),
                change,
            )
            .await;
        result
    }
}

struct Move {
    project: String,
    before: Directory,
    after: Directory,
}

impl Move {
    fn apply(&self, tx: &Transaction<'_>) -> Result<()> {
        if read(tx, &self.project)? != self.before {
            return Err(backend("project directory changed since relocation was checked").into());
        }
        let changed = tx.execute(
            "UPDATE daemon_config SET value = ?1, revision = ?2
               WHERE key = ?3 AND value = ?4 AND revision = ?5",
            params![
                self.after.path,
                self.after.revision,
                PROJECT_DIRECTORY,
                self.before.path,
                self.before.revision
            ],
        )?;
        if changed != 1 || read(tx, &self.project)? != self.after {
            return Err(
                backend("project directory update did not persist in the transaction").into(),
            );
        }
        Ok(())
    }
}

#[async_trait]
impl Evidence for Move {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        let project = self.project.clone();
        let row = snapshot.call(move |view| read(view.tx, &project)).await?;
        if row == self.after {
            Ok(true)
        } else if row == self.before {
            Ok(false)
        } else {
            Err(backend("undecided project directory update"))
        }
    }
}

fn read(tx: &Transaction<'_>, project: &str) -> Result<Directory> {
    let owner: bool = tx.query_row(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM projects LIMIT 2)) = 1
            AND EXISTS(SELECT 1 FROM projects WHERE project_id = ?1 AND id = ?1)",
        [project],
        |row| row.get(0),
    )?;
    if !owner {
        return Err(StoreError::Unrepresentable.into());
    }
    let (value, revision) = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END, revision
               FROM daemon_config WHERE key = ?1",
            params![PROJECT_DIRECTORY, PATH_BYTES as i64],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?
        .ok_or_else(|| backend("project directory record is missing"))?;
    let path = value
        .filter(|value| revision > 0 && path_text(Path::new(value)).is_some())
        .ok_or_else(|| backend("project directory record is damaged"))?;
    Ok(Directory { path, revision })
}

/// Longest project ID the reader materializes.
const PROJECT_ID_BYTES: i64 = 128;

enum StoppedDatabase {
    Absent,
    Empty,
    Open(Connection),
}

fn entry_size(root: &ConfinedDir, name: &str) -> Result<Option<i64>> {
    match fstatat(root, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) if SFlag::from_bits_truncate(found.st_mode) == SFlag::S_IFREG => {
            Ok(Some(found.st_size))
        }
        Ok(_) => Err(ConfinedError::WrongType(name.into()).into()),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

fn open_read_uri(database: &Path, options: &str) -> Result<Connection> {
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

fn open_stopped_read_only(root: &ConfinedDir, database: &Path) -> Result<StoppedDatabase> {
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        match root.check_file(name, FileAccess::Read) {
            Ok(()) => {}
            Err(ConfinedError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    if let Some(journal) = root.open_file_if_present("orch.db-journal", FileAccess::Read)? {
        let mut header = [0u8; 1];
        if (&journal).read(&mut header)? != 0 && header[0] != 0 {
            return Err(backend("database has an unfinished rollback journal").into());
        }
    }
    let Some(base) = entry_size(root, "orch.db")? else {
        return Ok(StoppedDatabase::Absent);
    };
    if base == 0 {
        return Ok(StoppedDatabase::Empty);
    }
    let logged = entry_size(root, "orch.db-wal")?.is_some_and(|bytes| bytes > 0);
    // Read a stopped database without creating -shm, checkpointing or writing:
    // over a non-empty WAL via unix-none with an in-memory index and no
    // checkpoint on close; otherwise as an immutable file.
    let conn = if logged {
        let conn = open_read_uri(database, "vfs=unix-none")?;
        conn.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )?;
        let mode: String =
            conn.pragma_update_and_check(None, "locking_mode", "EXCLUSIVE", |row| row.get(0))?;
        if mode != "exclusive" {
            return Err(SqliteError::Setting {
                name: "locking_mode",
                expected: "exclusive".into(),
                actual: mode,
            });
        }
        conn
    } else {
        open_read_uri(database, "immutable=1")?
    };
    for (name, expected) in [
        ("query_only", 1i64),
        ("mmap_size", 0),
        ("temp_store", 2),
        ("threads", 0),
    ] {
        conn.pragma_update(None, name, expected)?;
        let actual: i64 = conn.pragma_query_value(None, name, |row| row.get(0))?;
        if actual != expected {
            return Err(SqliteError::Setting {
                name,
                expected: expected.to_string(),
                actual: actual.to_string(),
            });
        }
    }
    conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_WORKER_THREADS, 0)?;
    let version =
        conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))? as usize;
    if version > migrations::SCHEMA_VERSION {
        return Err(backend(
            &SqliteError::NewerSchema {
                database: version,
                binary: migrations::SCHEMA_VERSION,
            }
            .to_string(),
        )
        .into());
    }
    if version == 0 {
        return Ok(StoppedDatabase::Empty);
    }
    Ok(StoppedDatabase::Open(conn))
}

fn inspect_start_binding_in(
    root: &ConfinedDir,
    database: &Path,
    project: &str,
) -> Result<StartBinding> {
    match open_stopped_read_only(root, database)? {
        StoppedDatabase::Absent => Ok(StartBinding::AbsentDatabase),
        StoppedDatabase::Empty => Ok(StartBinding::Uninitialized),
        StoppedDatabase::Open(mut conn) => {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
            binding(&tx, project)
        }
    }
}

fn inspect_unfinished_import_for_source(
    destination: &Path,
    project: &str,
    project_root: &Path,
) -> Result<bool> {
    let root = ConfinedDir::open(destination)?;
    let stat = fstat(&root).map_err(std::io::Error::from)?;
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
        return Ok(false);
    }
    let canonical_dest = destination.canonicalize()?;
    let named = ConfinedDir::open(&canonical_dest)?;
    let current = fstat(&named).map_err(std::io::Error::from)?;
    if (stat.st_dev, stat.st_ino) != (current.st_dev, current.st_ino) {
        return Ok(false);
    }
    // Never advise `orch import --resume` while a restore marker stands (R138).
    if root.has_entry(crate::data_dir::RESTORE_MARKER.as_ref())? {
        return Ok(false);
    }
    let canonical_source = project_root.canonicalize()?;
    let Some(source) = canonical_source.to_str() else {
        return Ok(false);
    };
    let Ok(limit) = progress_bounds::raw_limit(source) else {
        return Ok(false);
    };
    let Ok(limit) = i64::try_from(limit) else {
        return Ok(false);
    };
    let mut conn = match open_stopped_read_only(&root, &canonical_dest.join("orch.db"))? {
        StoppedDatabase::Open(conn) => conn,
        StoppedDatabase::Absent | StoppedDatabase::Empty => return Ok(false),
    };
    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    let value: Option<Option<String>> = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END
               FROM daemon_config WHERE key = ?1",
            params![format!("import:{project}"), limit],
            |row| row.get(0),
        )
        .optional()?;
    Ok(matches!(
        value,
        Some(Some(raw)) if progress_bounds::validate(&raw, source).is_ok()
    ))
}

fn binding(tx: &Transaction<'_>, project: &str) -> Result<StartBinding> {
    let barrier = format!("import:{project}");
    let completed = ImportComplete::key(project);
    let marked: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
        [&barrier],
        |row| row.get(0),
    )?;
    if marked {
        return Ok(StartBinding::UnfinishedImport);
    }
    // A project row or completion key is the identity; an unfinished import of
    // another project may have written only its barrier. Damaged text refuses
    // the whole read.
    let other: Option<Option<String>> = tx
        .query_row(
            "SELECT CASE WHEN octet_length(id) > 0 AND octet_length(id) <= ?2 THEN id END FROM (
                 SELECT project_id AS id FROM projects
                  WHERE project_id <> ?1
                 UNION ALL
                 SELECT substr(key, 8) AS id FROM daemon_config
                  WHERE substr(key, 1, 7) = 'import:' AND key <> ?3
                 UNION ALL
                 SELECT substr(key, 20) AS id FROM daemon_config
                  WHERE substr(key, 1, 19) = 'import-complete:v1:' AND key <> ?4
             ) ORDER BY id LIMIT 1",
            params![project, PROJECT_ID_BYTES, &barrier, &completed],
            |row| row.get(0),
        )
        .optional()?;
    match other {
        Some(Some(database)) => return Ok(StartBinding::OtherProject { database }),
        Some(None) => return Err(backend("project identity record is damaged").into()),
        None => {}
    }
    let owned: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM projects WHERE project_id = ?1 AND id = ?1)
             OR EXISTS(SELECT 1 FROM daemon_config WHERE key = ?2)",
        params![project, &completed],
        |row| row.get(0),
    )?;
    if owned {
        Ok(StartBinding::Admitted)
    } else {
        Ok(StartBinding::Uninitialized)
    }
}

fn path_text(path: &Path) -> Option<&str> {
    path.to_str().filter(|text| {
        text.len() <= PATH_BYTES
            && !text.contains('\0')
            && path.is_absolute()
            && path
                .components()
                .all(|part| matches!(part, Component::RootDir | Component::Normal(_)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::init::{Claim, seed};
    use crate::sqlite::test_support::{self, CommitControl, CommitFault};
    use rusqlite::Connection;

    struct Fixture {
        storage: SqliteStorage,
        control: CommitControl,
        data: Arc<DataDir>,
        old: PathBuf,
        new: PathBuf,
        temp: tempfile::TempDir,
    }

    fn owner() -> Caller {
        Caller {
            project: "invented".into(),
            principal: store::Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    impl Fixture {
        fn new() -> Self {
            let (temp, data) = crate::sqlite::test_data();
            let root = temp.path().canonicalize().unwrap();
            let old = root.join("original");
            let new = root.join("moved");
            seed(
                &data,
                &Claim {
                    project_id: "invented",
                    project_dir: old.to_str().unwrap(),
                    name: "invented",
                },
                false,
            )
            .unwrap();
            let data = Arc::new(data);
            let (storage, control) =
                test_support::open(data.clone(), StorageOptions::default()).unwrap();
            Self {
                storage,
                control,
                data,
                old,
                new,
                temp,
            }
        }

        async fn read(&self) -> (PathBuf, i64) {
            self.storage
                .recorded_project_directory(owner())
                .await
                .unwrap()
        }

        async fn move_from(
            &self,
            predecessor: &(PathBuf, i64),
            destination: &Path,
        ) -> store::Result<()> {
            self.storage
                .record_project_move(owner(), &predecessor.0, predecessor.1, destination)
                .await
        }
    }

    #[tokio::test]
    async fn confirmed_move_advances_the_init_revision_once() {
        let f = Fixture::new();
        let predecessor = f.read().await;
        assert_eq!(predecessor, (f.old.clone(), 1));
        f.move_from(&predecessor, &f.new).await.unwrap();
        assert!(f.move_from(&predecessor, &f.new).await.is_err());
        assert_eq!(f.read().await, (f.new.clone(), 2));
        f.storage.close().await.unwrap();
        let reopened = SqliteStorage::open(f.data.clone(), StorageOptions::default()).unwrap();
        assert_eq!(
            reopened.recorded_project_directory(owner()).await.unwrap(),
            (f.new, 2)
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn stale_concurrent_move_preserves_the_winner() {
        let f = Fixture::new();
        let predecessor = f.read().await;
        let other = f.temp.path().join("other");
        let (first, second) = tokio::join!(
            f.move_from(&predecessor, &f.new),
            f.move_from(&predecessor, &other)
        );
        let winner = match (first, second) {
            (Ok(()), Err(error)) => {
                assert!(
                    error
                        .to_string()
                        .contains("changed since relocation was checked")
                );
                f.new.clone()
            }
            (Err(error), Ok(())) => {
                assert!(
                    error
                        .to_string()
                        .contains("changed since relocation was checked")
                );
                other
            }
            pair => panic!("expected a single winner, got {pair:?}"),
        };
        assert_eq!(f.read().await, (winner, 2));
        f.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn inconsistent_update_rolls_back_the_path_and_revision() {
        let f = Fixture::new();
        let predecessor = f.read().await;
        let raw = Connection::open(f.data.database_path()).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER replace_moved_path AFTER UPDATE ON daemon_config
             WHEN NEW.key = 'project-directory' AND NEW.revision > OLD.revision BEGIN
                 UPDATE daemon_config SET value = OLD.value WHERE key = OLD.key;
             END;",
        )
        .unwrap();
        drop(raw);
        assert!(
            f.move_from(&predecessor, &f.new)
                .await
                .unwrap_err()
                .to_string()
                .contains("did not persist")
        );
        assert_eq!(f.read().await, predecessor);
        f.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_missing_record_is_never_created_by_relocation() {
        let f = Fixture::new();
        let predecessor = f.read().await;
        let raw = Connection::open(f.data.database_path()).unwrap();
        assert_eq!(
            raw.execute(
                "DELETE FROM daemon_config WHERE key = ?1",
                [PROJECT_DIRECTORY]
            )
            .unwrap(),
            1
        );
        drop(raw);
        let error = f.move_from(&predecessor, &f.new).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("project directory record is missing")
        );
        assert!(f.storage.recorded_project_directory(owner()).await.is_err());
        f.storage.close().await.unwrap();
        let raw = Connection::open(f.data.database_path()).unwrap();
        let count: i64 = raw
            .query_row(
                "SELECT count(*) FROM daemon_config WHERE key = ?1",
                [PROJECT_DIRECTORY],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn start_binding_names_an_unfinished_import_and_another_project() {
        let f = Fixture::new();
        assert_eq!(
            f.storage.start_binding(owner()).await.unwrap(),
            StartBinding::Admitted
        );
        let other = Caller {
            project: "other".into(),
            ..owner()
        };
        assert_eq!(
            f.storage.start_binding(other).await.unwrap(),
            StartBinding::OtherProject {
                database: "invented".into()
            }
        );
        let raw = Connection::open(f.data.database_path()).unwrap();
        raw.execute(
            "INSERT INTO daemon_config VALUES('import:stranger','{}',1)",
            [],
        )
        .unwrap();
        assert_eq!(
            f.storage.start_binding(owner()).await.unwrap(),
            StartBinding::OtherProject {
                database: "stranger".into()
            }
        );
        raw.execute(
            "INSERT INTO daemon_config VALUES('import:invented','{}',1)",
            [],
        )
        .unwrap();
        drop(raw);
        // The project's own barrier is the guidance the owner can act on.
        assert_eq!(
            f.storage.start_binding(owner()).await.unwrap(),
            StartBinding::UnfinishedImport
        );
        let worker = Caller {
            principal: store::Principal::Worker {
                identity: "synthetic".into(),
            },
            ..owner()
        };
        assert!(f.storage.start_binding(worker).await.is_err());
        f.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn ambiguous_commit_is_settled_against_the_path_and_revision() {
        for (fault, committed) in [
            (CommitFault::CommittedUnknown, true),
            (CommitFault::RolledBackUnknown, false),
        ] {
            let f = Fixture::new();
            let predecessor = f.read().await;
            f.control.arm(fault).unwrap();
            let result =
                tokio::time::timeout(Duration::from_secs(5), f.move_from(&predecessor, &f.new))
                    .await
                    .expect("move settlement timed out");
            if committed {
                result.unwrap();
            } else {
                assert!(
                    matches!(&result, Err(StoreError::Backend(error)) if error.to_string() == "daemon write did not commit"),
                    "{result:?}"
                );
            }
            assert_eq!(
                f.read().await,
                if committed {
                    (f.new.clone(), 2)
                } else {
                    predecessor
                }
            );
            f.storage.close().await.unwrap();
        }
    }

    fn db_files(data: &DataDir) -> std::collections::BTreeMap<&'static str, Vec<u8>> {
        ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"]
            .into_iter()
            .filter_map(|name| {
                let path = data.database_path().with_file_name(name);
                std::fs::read(path).ok().map(|bytes| (name, bytes))
            })
            .collect()
    }

    fn backup_names(data: &DataDir) -> Vec<String> {
        let dir = data.database_path().with_file_name("backups");
        let mut names = match std::fs::read_dir(dir) {
            Ok(entries) => entries
                .map(|entry| {
                    entry
                        .expect("read backup directory entry")
                        .file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("cannot read backups directory: {error}"),
        };
        names.sort();
        names
    }

    fn schema_version_read_only(data: &DataDir) -> usize {
        let conn = open_read_uri(&data.database_path(), "immutable=1")
            .expect("open older database immutably");
        conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .expect("read user_version") as usize
    }

    fn seed_older_schema(data: &DataDir, version: usize) {
        let mut conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open writer for older schema fixture");
        migrations::apply_migrations(
            data,
            &mut conn,
            &migrations::SHIPPED_STEPS[..version],
            migrations::DiskSpace {
                available: 100 * 1024 * 1024 * 1024,
                total: 200 * 1024 * 1024 * 1024,
            },
        )
        .expect("apply predecessor schema prefix");
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("checkpoint predecessor schema");
    }

    #[test]
    fn read_only_admission_refuses_wrong_older_project_without_migration_or_backup() {
        let older = migrations::SCHEMA_VERSION - 1;
        for (kind, sql) in [
            (
                "projects-row",
                "INSERT INTO projects(project_id,id,name,status,created_at,revision) \
                 VALUES('project-b','project-b','project-b','active',1,1)",
            ),
            (
                "import-barrier",
                "INSERT INTO daemon_config(key,value,revision) VALUES('import:project-b','{}',1)",
            ),
            (
                "import-complete",
                "INSERT INTO daemon_config(key,value,revision) \
                 VALUES('import-complete:v1:project-b','{}',1)",
            ),
        ] {
            let (_temp, data) = crate::sqlite::test_data();
            seed_older_schema(&data, older);
            {
                let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open writer to seed foreign identity");
                writer
                    .execute_batch(sql)
                    .expect("seed foreign older project");
                writer
                    .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                    .expect("checkpoint foreign seed");
            }
            let before_files = db_files(&data);
            let before_backups = backup_names(&data);
            let selected = Caller {
                project: "project-a".into(),
                ..owner()
            };

            let binding = SqliteStorage::inspect_start_binding(&data, &selected)
                .expect("read-only inspection must classify wrong older project");
            assert_eq!(
                binding,
                StartBinding::OtherProject {
                    database: "project-b".into(),
                },
                "{kind}"
            );
            assert_eq!(schema_version_read_only(&data), older, "{kind}");
            assert_eq!(db_files(&data), before_files, "{kind}");
            assert_eq!(backup_names(&data), before_backups, "{kind}");
            assert!(before_backups.is_empty(), "{kind}");
        }
    }

    #[test]
    fn read_only_admission_keeps_absent_and_uninitialized_databases_untouched() {
        let (_temp, data) = crate::sqlite::test_data();
        assert!(!data.database_path().exists());
        assert_eq!(
            SqliteStorage::inspect_start_binding(&data, &owner())
                .expect("absent database classification"),
            StartBinding::AbsentDatabase
        );
        assert!(!data.database_path().exists(), "absent DB must stay absent");
        assert!(backup_names(&data).is_empty());

        // An empty 0-byte database file stays 0 bytes and unmigrated.
        data.root()
            .create_file("orch.db")
            .expect("create empty synthetic db");
        let before = db_files(&data);
        assert_eq!(
            SqliteStorage::inspect_start_binding(&data, &owner())
                .expect("empty database classification"),
            StartBinding::Uninitialized
        );
        assert_eq!(db_files(&data), before);
        assert!(backup_names(&data).is_empty());

        // A migrated database with zero project identity stays unmigrated/unowned.
        let (_temp2, schema_only) = crate::sqlite::test_data();
        let older = migrations::SCHEMA_VERSION - 1;
        seed_older_schema(&schema_only, older);
        let before_schema = db_files(&schema_only);
        assert_eq!(
            SqliteStorage::inspect_start_binding(&schema_only, &owner())
                .expect("schema-only database classification"),
            StartBinding::Uninitialized
        );
        assert_eq!(schema_version_read_only(&schema_only), older);
        assert_eq!(db_files(&schema_only), before_schema);
        assert!(backup_names(&schema_only).is_empty());
    }

    #[test]
    fn read_only_admission_reads_wal_only_barrier_and_refuses_hot_journal_and_newer_schema() {
        // WAL-only barrier without touching -wal or creating -shm.
        let (_temp, source) = crate::sqlite::test_data();
        seed_older_schema(&source, migrations::SCHEMA_VERSION - 1);
        let writer = open_connection(&source, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open writer for WAL-only barrier");
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES('import:invented','{}',1)",
                [],
            )
            .expect("insert WAL-only barrier");
        let (_copy_temp, copy) = crate::sqlite::test_data();
        for (name, bytes) in db_files(&source) {
            if name == "orch.db-shm" {
                continue;
            }
            let path = copy.database_path().with_file_name(name);
            std::fs::write(&path, bytes).expect("copy synthetic db file");
        }
        drop(writer);
        assert!(
            !db_files(&copy)
                .get("orch.db-wal")
                .expect("copied wal")
                .is_empty()
        );
        assert!(!copy.database_path().with_file_name("orch.db-shm").exists());
        let before = db_files(&copy);
        assert_eq!(
            SqliteStorage::inspect_start_binding(&copy, &owner())
                .expect("read WAL-only unfinished import"),
            StartBinding::UnfinishedImport
        );
        assert_eq!(db_files(&copy), before);
        assert!(!copy.database_path().with_file_name("orch.db-shm").exists());

        // Hot rollback journal refuses without recovering or mutating.
        let (_jtemp, jdata) = crate::sqlite::test_data();
        seed_older_schema(&jdata, migrations::SCHEMA_VERSION - 1);
        let mut header = vec![0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7];
        header.resize(512, 0);
        std::fs::write(
            jdata.database_path().with_file_name("orch.db-journal"),
            header,
        )
        .expect("write synthetic hot journal");
        let before_journal = db_files(&jdata);
        let err = SqliteStorage::inspect_start_binding(&jdata, &owner())
            .expect_err("hot rollback journal must refuse");
        assert!(err.to_string().contains("rollback journal"), "{err}");
        assert_eq!(db_files(&jdata), before_journal);

        // Newer schema refuses unchanged.
        let (_ntemp, ndata) = crate::sqlite::test_data();
        let raw = Connection::open(ndata.database_path()).expect("open synthetic newer db");
        raw.pragma_update(
            None,
            "user_version",
            (migrations::SCHEMA_VERSION + 1) as i64,
        )
        .expect("set newer schema version");
        drop(raw);
        let before_newer = db_files(&ndata);
        let err = SqliteStorage::inspect_start_binding(&ndata, &owner())
            .expect_err("newer schema must refuse");
        assert!(err.to_string().contains("newer than binary"), "{err}");
        assert_eq!(db_files(&ndata), before_newer);

        // Symlinked orch.db refuses without following.
        let (_stemp, sdata) = crate::sqlite::test_data();
        std::os::unix::fs::symlink(copy.database_path(), sdata.database_path())
            .expect("plant symlinked orch.db");
        assert!(SqliteStorage::inspect_start_binding(&sdata, &owner()).is_err());

        // Non-owner principal refuses before touching files.
        let worker = Caller {
            principal: store::Principal::Worker {
                identity: "synthetic-worker".into(),
            },
            ..owner()
        };
        assert!(SqliteStorage::inspect_start_binding(&copy, &worker).is_err());
    }

    #[tokio::test]
    async fn correct_older_project_admits_and_preserves_upgrade_path() {
        let older = migrations::SCHEMA_VERSION - 1;
        let (_temp, data) = crate::sqlite::test_data();
        seed_older_schema(&data, older);
        {
            let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open writer for owned predecessor");
            writer
                .execute(
                    "INSERT INTO projects(project_id,id,name,status,created_at,revision) \
                     VALUES('invented','invented','invented','active',1,1)",
                    [],
                )
                .expect("insert owned project row");
            writer
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint owned project");
        }
        assert_eq!(
            SqliteStorage::inspect_start_binding(&data, &owner())
                .expect("owned older project must be admitted"),
            StartBinding::Admitted
        );
        assert!(
            migrations::upgrade_pending(&data).expect("probe upgrade_pending on admitted project")
        );
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open storage to upgrade admitted older project");
        assert_eq!(
            storage
                .start_binding(owner())
                .await
                .expect("post-upgrade binding"),
            StartBinding::Admitted
        );
        storage.close().await.expect("close upgraded storage");
        assert_eq!(schema_version_read_only(&data), migrations::SCHEMA_VERSION);
        let backups = backup_names(&data);
        assert!(
            backups
                .iter()
                .any(|name| name.starts_with(&format!("pre-migration-v{older}-"))),
            "expected pre-migration backup for admitted upgrade, got {backups:?}"
        );
    }

    #[test]
    fn unfinished_import_for_source_matches_only_authorized_unfinished_barrier() {
        let temp = tempfile::tempdir().expect("create synthetic root");
        let root = temp
            .path()
            .canonicalize()
            .expect("canonical synthetic root");
        let project_a = root.join("project-a");
        let project_b = root.join("project-b");
        std::fs::create_dir(&project_a).expect("create project-a dir");
        std::fs::create_dir(&project_b).expect("create project-b dir");

        let dest = root.join("dest");
        let data = crate::data_dir::DataDir::acquire(
            &dest,
            &crate::data_dir::Holder {
                kind: crate::data_dir::LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("acquire synthetic destination");
        let lock_before = std::fs::read(dest.join("orch.lock")).expect("read initial lock bytes");
        drop(data);

        // Absent orch.db -> false, orch.db stays absent, orch.lock untouched.
        {
            let guard = ImportGuard::acquire(&dest).expect("acquire read-only import guard");
            assert!(
                !SqliteStorage::has_unfinished_import_for_source(
                    &guard,
                    &dest,
                    &owner(),
                    &project_a,
                )
                .expect("absent db check")
            );
        }
        assert!(!dest.join("orch.db").exists());
        assert_eq!(
            std::fs::read(dest.join("orch.lock")).expect("read lock bytes"),
            lock_before
        );

        // Seed an unfinished import barrier for project_a on an older schema.
        let data = crate::data_dir::DataDir::acquire(
            &dest,
            &crate::data_dir::Holder {
                kind: crate::data_dir::LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("reacquire destination to seed unfinished import");
        let older = migrations::SCHEMA_VERSION - 1;
        seed_older_schema(&data, older);
        let progress = serde_json::json!({
            "source": project_a.to_str().expect("utf8 project_a"),
            "status": "unfinished"
        })
        .to_string();
        {
            let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open writer to seed progress barrier");
            writer
                .execute(
                    "INSERT INTO daemon_config(key,value,revision) VALUES('import:invented',?1,1)",
                    [&progress],
                )
                .expect("insert unfinished progress row");
            writer
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("checkpoint unfinished progress");
        }
        let lock_seeded = std::fs::read(dest.join("orch.lock")).expect("read seeded lock bytes");
        let files_before = db_files(&data);
        let backups_before = backup_names(&data);
        drop(data);

        {
            let guard = ImportGuard::acquire(&dest).expect("acquire read-only guard");
            assert!(
                SqliteStorage::has_unfinished_import_for_source(
                    &guard,
                    &dest,
                    &owner(),
                    &project_a,
                )
                .expect("matching unfinished import")
            );
            // Wrong source directory must not match.
            assert!(
                !SqliteStorage::has_unfinished_import_for_source(
                    &guard,
                    &dest,
                    &owner(),
                    &project_b,
                )
                .expect("mismatched source dir")
            );
            // Wrong project ID must not match.
            let other = Caller {
                project: "other".into(),
                ..owner()
            };
            assert!(
                !SqliteStorage::has_unfinished_import_for_source(
                    &guard,
                    &dest,
                    &other,
                    &project_a,
                )
                .expect("mismatched project id")
            );
        }
        assert_eq!(
            std::fs::read(dest.join("orch.lock")).expect("read lock bytes after probe"),
            lock_seeded
        );
        // Restore marker suppresses import-resume advice (R138 owns recovery).
        std::fs::write(dest.join(crate::data_dir::RESTORE_MARKER), b"restore")
            .expect("seed restore marker");
        {
            let guard = ImportGuard::acquire(&dest).expect("acquire read-only guard with marker");
            assert!(
                !SqliteStorage::has_unfinished_import_for_source(
                    &guard,
                    &dest,
                    &owner(),
                    &project_a,
                )
                .expect("restore marker check")
            );
        }
        std::fs::remove_file(dest.join(crate::data_dir::RESTORE_MARKER))
            .expect("remove synthetic restore marker");
        let check_data = crate::data_dir::DataDir::acquire(
            &dest,
            &crate::data_dir::Holder {
                kind: crate::data_dir::LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("reacquire to verify unchanged files");
        assert_eq!(schema_version_read_only(&check_data), older);
        assert_eq!(db_files(&check_data), files_before);
        assert_eq!(backup_names(&check_data), backups_before);
    }
}
