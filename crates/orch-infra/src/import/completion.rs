//! Signed v1 completion contract shared by offline import and its readers.
use serde::{Deserialize, Serialize};

pub const LEGACY_PATHS: [&str; 6] = [
    "agents/_index.json",
    "context/_index.json",
    "goals/_index.json",
    "messages/_index.json",
    "state.json",
    "tasks/_index.json",
];
pub const LEGACY_FAMILY: &str = "legacy_file_v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyFile {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}
impl LegacyFile {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !LEGACY_PATHS.contains(&self.path.as_str())
            || self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err("invalid legacy file manifest");
        }
        Ok(())
    }
    pub fn entity_id(&self) -> Result<String, &'static str> {
        self.validate()?;
        serde_json::to_string(&(&self.path, self.size)).map_err(|_| "invalid legacy tuple")
    }
    pub fn from_row(id: &str, sha256: String) -> Result<Self, &'static str> {
        let (path, size): (String, u64) =
            serde_json::from_str(id).map_err(|_| "invalid legacy tuple")?;
        let file = Self { path, size, sha256 };
        if file.entity_id()? != id {
            return Err("noncanonical legacy tuple");
        }
        Ok(file)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportComplete {
    pub version: u32,
    pub project_id: String,
    pub project_dir_dev: u64,
    pub project_dir_ino: u64,
    pub completed_at: i64,
    #[serde(deserialize_with = "bounded_legacy_paths")]
    pub legacy_files: Vec<String>,
}
impl ImportComplete {
    pub fn key(project: &str) -> String {
        format!("import-complete:v1:{project}")
    }
    pub fn validate(&self, project: &str, files: &[LegacyFile]) -> Result<(), &'static str> {
        if self.version != 1
            || self.project_id != project
            || crate::data_dir::paths::validate_project_id(project).is_err()
            || self.legacy_files.len() > LEGACY_PATHS.len()
            || self.legacy_files.windows(2).any(|p| p[0] >= p[1])
            || self
                .legacy_files
                .iter()
                .any(|p| !LEGACY_PATHS.contains(&p.as_str()))
        {
            return Err("invalid import completion");
        }
        let mut paths = Vec::new();
        for file in files {
            file.validate()?;
            paths.push(file.path.clone());
        }
        paths.sort();
        if paths != self.legacy_files {
            return Err("completion manifest inventory differs");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_tuple_is_canonical_and_allowlisted() {
        let hash = "a".repeat(64);
        for id in [
            r#"["state.json", 1]"#,
            r#"["state.json",1.0]"#,
            r#"["state.json",-1]"#,
            r#"["../state.json",1]"#,
            r#"["state.json",1,2]"#,
        ] {
            assert!(LegacyFile::from_row(id, hash.clone()).is_err(), "{id}");
        }
        let id = r#"["state.json",18446744073709551615]"#;
        assert_eq!(
            LegacyFile::from_row(id, hash).unwrap().entity_id().unwrap(),
            id
        );
    }
    #[test]
    fn completion_rejects_duplicate_fields_and_unknown_version() {
        assert!(serde_json::from_str::<ImportComplete>(r#"{"version":1,"version":1,"project_id":"x","project_dir_dev":1,"project_dir_ino":2,"completed_at":0,"legacy_files":[]}"#).is_err());
        let mut record = ImportComplete {
            version: 1,
            project_id: "x".into(),
            project_dir_dev: 1,
            project_dir_ino: 2,
            completed_at: 0,
            legacy_files: vec![],
        };
        assert!(record.validate("x", &[]).is_ok());
        record.version = 2;
        assert!(record.validate("x", &[]).is_err());
    }
}

/// Original confined identities, retained across an interrupted import.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyPin {
    pub path: String,
    pub root: (u64, u64),
    pub directory: Option<(u64, u64)>,
    pub file: Option<(u64, u64)>,
    pub size: u64,
    pub sha256: String,
}
impl LegacyPin {
    /// An absent file has no parent-file identity to preserve. A newly listed
    /// entity directory without an index does not turn an absent index present.
    pub(crate) fn matches_baseline(&self, current: &Self) -> bool {
        self.path == current.path
            && self.root == current.root
            && self.file == current.file
            && self.size == current.size
            && self.sha256 == current.sha256
            && (self.file.is_none() || self.directory == current.directory)
    }
    pub fn manifest(&self) -> Option<LegacyFile> {
        self.file.map(|_| LegacyFile {
            path: self.path.clone(),
            size: self.size,
            sha256: self.sha256.clone(),
        })
    }
}

/// Fixed, content-free refusal texts shared by every completion reader.
pub const INCOMPATIBLE_SCHEMA: &str = "incompatible destination schema";
pub const INTEGRITY_FAILED: &str = "destination failed its integrity check";

#[derive(Debug)]
enum Refusal {
    Schema,
    Integrity,
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Schema => INCOMPATIBLE_SCHEMA,
            Self::Integrity => INTEGRITY_FAILED,
        })
    }
}
impl std::error::Error for Refusal {}

#[derive(Debug, PartialEq, Eq)]
enum Admission {
    /// The ledger and `user_version` equal this binary's migrations.
    Matching,
    /// An empty database holds no migration input.
    Uninitialised,
}

/// Signed pre-writer destination admission (escalation 21, X-1), read-only.
/// Admit only the exact schema this binary ships or a database that holds no
/// schema object at all; never migrate, copy or sort. Callers apply it before
/// interpreting any row, including before an absent-marker early return.
fn admit_schema(conn: &rusqlite::Connection) -> Result<Admission, Box<dyn std::error::Error>> {
    let binary = crate::sqlite::migrations::SCHEMA_VERSION as i64;
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version == 0 {
        let objects: i64 = conn.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )?;
        return if objects == 0 {
            Ok(Admission::Uninitialised)
        } else {
            Err(Refusal::Schema.into())
        };
    }
    if version != binary {
        return Err(Refusal::Schema.into());
    }
    // Same agreement the migration layer demands, plus the table the completion
    // reader needs. Any failure to read this ledger is an incompatible schema.
    let ledger = || -> rusqlite::Result<bool> {
        let mut statement =
            conn.prepare("SELECT version FROM schema_migrations ORDER BY version LIMIT ?1")?;
        let versions: Vec<i64> = statement
            .query_map([binary + 1], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let config: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='daemon_config')",
            [],
            |r| r.get(0),
        )?;
        Ok(config && versions == (1..=binary).collect::<Vec<_>>())
    };
    match ledger() {
        Ok(true) => Ok(Admission::Matching),
        _ => Err(Refusal::Schema.into()),
    }
}

/// SQLite's page, index and constraint check over the whole destination. Only
/// the single healthy result `ok` passes; the first problem line is dropped
/// unread so a refusal carries no stored content.
fn quick_check(conn: &rusqlite::Connection) -> Result<(), Box<dyn std::error::Error>> {
    let mut statement = conn.prepare("PRAGMA quick_check")?;
    let mut rows = statement.query([])?;
    let healthy = match rows.next()? {
        Some(row) => row.get::<_, String>(0)? == "ok",
        None => false,
    };
    if !healthy || rows.next()?.is_some() {
        return Err(Refusal::Integrity.into());
    }
    Ok(())
}

/// Compatibility reader for non-selected callers. Production import always
/// supplies its invocation ledger through `read_completion_with_budget`.
pub fn read_completion(
    destination: &std::path::Path,
    project: &str,
    _scratch: &std::path::Path,
) -> Result<Option<(ImportComplete, Vec<LegacyFile>)>, String> {
    read_completion_with_budget(
        destination,
        project,
        &super::memory::Budget::new(Default::default()),
    )
    .map(|r| r.completion)
}

/// The reservation follows the returned marker and manifest through publication.
pub struct BudgetedCompletion {
    pub completion: Option<(ImportComplete, Vec<LegacyFile>)>,
    _reservation: super::memory::Reservation,
    _shm: super::memory::Reservation,
}
pub fn read_completion_with_budget(
    destination: &std::path::Path,
    project: &str,
    budget: &super::memory::Budget,
) -> Result<BudgetedCompletion, String> {
    read_snapshot(destination, project, false, budget, None)
}

#[derive(Debug, thiserror::Error)]
pub enum CompletionError {
    #[error(transparent)]
    Memory(#[from] super::memory::MemoryFailure),
    /// The destination's schema is not the exact one this binary ships.
    #[error("incompatible destination schema")]
    Schema,
    #[error("invalid import completion snapshot")]
    InvalidSnapshot,
}
/// Same locked snapshot as `read_completion_with_budget`, using the invocation's
/// destination context: the snapshot is also admitted against the destination's
/// WAL, journal and shared-memory lengths and installs the shared heap policy.
/// A latched ledger failure is returned typed; anything else is the fixed text.
pub fn read_completion_with_memory(
    destination: &std::path::Path,
    project: &str,
    memory: &crate::sqlite::SqliteMemory,
) -> Result<BudgetedCompletion, CompletionError> {
    read_snapshot(destination, project, false, memory.budget(), Some(memory)).map_err(|reason| {
        match memory.budget().failure() {
            Some(error) => error.into(),
            None if reason == INCOMPATIBLE_SCHEMA => CompletionError::Schema,
            None => CompletionError::InvalidSnapshot,
        }
    })
}

/// Full native, reference and physical-byte validation in the locked snapshot.
pub fn verify_completion(
    destination: &std::path::Path,
    project: &str,
    budget: &super::memory::Budget,
) -> Result<BudgetedCompletion, String> {
    let found = read_snapshot(destination, project, true, budget, None)?;
    if found.completion.is_none() {
        return Err("invalid import completion snapshot".into());
    }
    Ok(found)
}

fn read_snapshot(
    destination: &std::path::Path,
    project: &str,
    integrity: bool,
    budget: &super::memory::Budget,
    memory: Option<&crate::sqlite::SqliteMemory>,
) -> Result<BudgetedCompletion, String> {
    // Bounds metadata SQL strings, schema inventory, marker decode, manifests,
    // file descriptors and traversal state, including returned values. SQL's
    // process-wide heap is separately reserved once on this same ledger.
    let reservation = budget
        .reserve(super::memory::Mechanism::Orch, 4 * 1024 * 1024)
        .map_err(|e| e.to_string())?;
    // WAL index mappings are outside SQLite's malloc heap. Inspect lengths
    // without opening/closing a database inode (which could drop POSIX locks).
    let root = crate::data_dir::confined::ConfinedDir::open(destination)
        .map_err(|_| "invalid import completion snapshot".to_owned())?;
    let length = |name: &str| -> Result<u64, String> {
        match nix::sys::stat::fstatat(&root, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                u64::try_from(stat.st_size).map_err(|_| "invalid import completion snapshot".into())
            }
            Err(nix::errno::Errno::ENOENT) => Ok(0),
            Err(_) => Err("invalid import completion snapshot".into()),
        }
    };
    let wal = length("orch.db-wal")?;
    // Minimum page size is 512. Each 4096 frames uses 32768 index bytes;
    // include an extra region for the smaller first region and headers.
    let index = (wal / 512 / 4096)
        .checked_add(2)
        .and_then(|n| n.checked_mul(32768))
        .ok_or_else(|| budget.overflow(super::memory::Mechanism::Log).to_string())?;
    let shm = budget
        .reserve(
            super::memory::Mechanism::Log,
            length("orch.db-shm")?.max(index),
        )
        .map_err(|e| e.to_string())?;
    let heap = budget
        .sqlite_heap(128 * 1024 * 1024)
        .map_err(|e| e.to_string())?;
    let bootstrap = rusqlite::Connection::open_in_memory()
        .map_err(|_| budget.opaque_heap_failure().to_string())?;
    bootstrap
        .pragma_update(None, "hard_heap_limit", heap as i64)
        .map_err(|_| budget.opaque_heap_failure().to_string())?;
    let effective: i64 = bootstrap
        .pragma_query_value(None, "hard_heap_limit", |r| r.get(0))
        .map_err(|_| budget.opaque_heap_failure().to_string())?;
    if effective <= 0 || effective as u64 > heap {
        return Err(budget.opaque_heap_failure().to_string());
    }
    drop(bootstrap);
    use rusqlite::OptionalExtension;
    let read = || -> Result<_, Box<dyn std::error::Error>> {
        let root = crate::data_dir::confined::ConfinedDir::open(destination)?;
        match root.check_file("orch.db", crate::data_dir::confined::FileAccess::Untrusted) {
            Ok(_) => (),
            Err(crate::data_dir::confined::ConfinedError::Io(e))
                if e.kind() == std::io::ErrorKind::NotFound =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        }
        for name in ["orch.db-wal", "orch.db-shm"] {
            match root.check_file(name, crate::data_dir::confined::FileAccess::Untrusted) {
                Ok(_) => (),
                Err(crate::data_dir::confined::ConfinedError::Io(e))
                    if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let mut snapshot = ImportSnapshot::open_with(destination, false, memory)?;
        let tx = snapshot.connection.transaction()?;
        // Before any row is read or any early return is taken.
        if admit_schema(&tx)? == Admission::Uninitialised {
            return Ok(None);
        }
        let value: Option<String> = tx
            .query_row(
                "SELECT value FROM daemon_config WHERE key=?1 AND length(CAST(value AS BLOB))<=4096",
                [ImportComplete::key(project)],
                |r| {
                    let value = r.get_ref(0)?.as_str().map_err(|_| rusqlite::Error::InvalidQuery)?;
                    if value.len() > 4096 { return Err(rusqlite::Error::InvalidQuery); }
                    Ok(value.to_owned())
                },
            )
            .optional()?;
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM daemon_config WHERE substr(key,1,16)='import-complete:'",
            [],
            |r| r.get(0),
        )?;
        let Some(value) = value else {
            if count != 0 {
                return Err("destination contains another completed import".into());
            }
            return Ok(None);
        };
        let unfinished: i64 = tx.query_row(
            "SELECT count(*) FROM daemon_config WHERE substr(key,1,7)='import:'",
            [],
            |r| r.get(0),
        )?;
        if count != 1 || unfinished != 0 {
            return Err("conflicting import markers".into());
        }
        let complete: ImportComplete = serde_json::from_str(&value)?;
        let oversized: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM import_manifest WHERE project_id=?1 AND entity='legacy_file_v1' AND (length(CAST(entity_id AS BLOB))>128 OR length(CAST(source_sha256 AS BLOB))<>64))",[project],|r|r.get(0))?;
        if oversized {
            return Err("invalid legacy manifest length".into());
        }
        let mut statement = tx.prepare("SELECT entity_id,source_sha256,imported_at FROM import_manifest WHERE project_id=?1 AND entity='legacy_file_v1' ORDER BY entity_id")?;
        let mut rows = statement.query([project])?;
        let mut files = Vec::new();
        while let Some(row) = rows.next()? {
            if files.len() == LEGACY_PATHS.len() {
                return Err("too many legacy manifests".into());
            }
            // Reserved tuples are tiny; reject corrupt oversized records before
            // materializing their payload in the caller.
            let id = row.get_ref(0)?.as_str()?;
            let hash = row.get_ref(1)?.as_str()?;
            if id.len() > 128 || hash.len() != 64 {
                return Err("invalid manifest columns".into());
            }
            let (id, hash) = (id.to_owned(), hash.to_owned());
            let timestamp: i64 = row.get(2)?;
            if timestamp != complete.completed_at {
                return Err("legacy manifest completion time differs".into());
            }
            files.push(LegacyFile::from_row(&id, hash)?);
        }
        complete.validate(project, &files)?;
        Ok(Some((complete, files)))
    };
    let check = |found: Option<_>| -> Result<_, Box<dyn std::error::Error>> {
        // The read snapshot above is closed, so its read mark cannot hold back
        // SQLite's housekeeping. The same guard still excludes every other user.
        if integrity && found.is_some() {
            let mut snapshot = ImportSnapshot::open_with(destination, true, None)?;
            let tx = snapshot.connection.transaction()?;
            quick_check(&tx)?;
            super::content::verify(&tx, &snapshot._root, project)?;
            crate::sqlite::import_integrity::verify(&tx, &snapshot._root, project, budget)?;
        }
        Ok(found)
    };
    read()
        .and_then(check)
        .map(|completion| BudgetedCompletion {
            completion,
            _reservation: reservation,
            _shm: shm,
        })
        .map_err(|error| {
            let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
            while let Some(current) = cause {
                if let Some(sql) = current.downcast_ref::<rusqlite::Error>()
                    && sql.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory)
                {
                    budget.opaque_heap_failure();
                }
                cause = current.source();
            }
            match error.downcast_ref::<Refusal>() {
                Some(refusal) => refusal.to_string(),
                None if integrity => Refusal::Integrity.to_string(),
                None => "invalid import completion snapshot".into(),
            }
        })
}

/// Inputs whose native prefixes have already been checked by the offline caller.
/// The final transaction rechecks their durable inventory and checkpoint state.
pub struct FinishImport {
    pub source: String,
    pub inventory: super::ImportInventory,
    pub state: std::sync::Arc<super::StatePlan>,
    pub events: super::EventInventory,
    pub attachments: super::AttachmentInventory,
    pub directory: (u64, u64),
    pub preapproval: bool,
}

/// Selected completion input. Immutable catalogues keep allocation ownership
/// through validation, commit, rollback and retained receipt consumption.
pub struct AdmittedFinishImport {
    pub source: String,
    pub inventory: super::AdmittedImportInventory,
    pub state: std::sync::Arc<super::StatePlan>,
    pub events: super::AdmittedEventInventory,
    pub attachments: super::AdmittedAttachmentInventory,
    pub directory: (u64, u64),
    pub preapproval: bool,
}

/// A consistent read of the import's own destination, never of a 1.0 source.
/// The caller must hold its existing ImportGuard until this connection drops.
/// SQLite alone may maintain this destination's WAL index and WAL; no scratch,
/// migrations or writable SQL connection is involved.
pub(crate) struct ImportSnapshot {
    pub(crate) connection: rusqlite::Connection,
    _root: crate::data_dir::confined::ConfinedDir,
    _heap: Option<crate::sqlite::heap::HeapPolicy>,
    _reservation: Option<super::memory::Reservation>,
}
impl ImportSnapshot {
    /// The selected invocation's snapshot: its handle and path copies are
    /// reserved first, the destination's log lengths are admitted and the shared
    /// heap policy is held for the life of the connection.
    pub(crate) fn open_with_memory(
        destination: &std::path::Path,
        memory: &crate::sqlite::SqliteMemory,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open_with(destination, false, Some(memory))
    }
    /// `integrity` opens the handle for the whole-destination integrity pass:
    /// SQLite does not parse CHECK constraints for a read-only handle, so
    /// `PRAGMA quick_check` needs a handle opened for writing but made
    /// `query_only` before any statement. It can change no table or row, and
    /// SQLite's own sidecar housekeeping stays within escalation 18. Open it
    /// only after a read-only handle has read the same destination, which
    /// refuses a hot rollback journal that a writable handle would recover.
    fn open_with(
        destination: &std::path::Path,
        integrity: bool,
        memory: Option<&crate::sqlite::SqliteMemory>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
        use nix::sys::stat::fstat;
        let reservation = match memory {
            Some(memory) => {
                let bytes = destination
                    .as_os_str()
                    .len()
                    .checked_mul(3)
                    .and_then(|n| n.checked_add(std::mem::size_of::<Self>()))
                    .ok_or_else(|| memory.budget().overflow(super::memory::Mechanism::Orch))?;
                Some(
                    memory
                        .budget()
                        .reserve(super::memory::Mechanism::Orch, bytes as u64)?,
                )
            }
            None => None,
        };
        let root = ConfinedDir::open(destination)?;
        let stat = fstat(&root)?;
        if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
            return Err("import destination must remain private".into());
        }
        // SQLite owns its descriptors and rejects /proc aliases with NOFOLLOW.
        // Match the canonical name to the pinned directory before handing it to
        // SQLite. The private root and caller's import lock exclude replacement
        // by other users and cooperating importers, as for ordinary data reads.
        let destination = destination.canonicalize()?;
        let named = ConfinedDir::open(&destination)?;
        let current = fstat(&named)?;
        if (stat.st_dev, stat.st_ino) != (current.st_dev, current.st_ino) {
            return Err("import destination changed".into());
        }
        for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
            match root.check_file(name, FileAccess::Untrusted) {
                Ok(()) => (),
                Err(ConfinedError::Io(e))
                    if name != "orch.db" && e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let heap = match memory {
            Some(memory) => {
                memory.admit(&root)?;
                Some(crate::sqlite::heap::HeapPolicy::install_with_memory(
                    memory,
                )?)
            }
            None => None,
        };
        let access = if integrity {
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
        } else {
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
        };
        let connection = rusqlite::Connection::open_with_flags(
            destination.join("orch.db"),
            access | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        if integrity {
            connection.pragma_update(None, "query_only", true)?;
        }
        connection.pragma_update(None, "mmap_size", 0i64)?;
        connection.pragma_update(None, "temp_store", 2i64)?;
        connection.pragma_update(None, "threads", 0i64)?;
        if memory.is_some() {
            crate::sqlite::heap::HeapPolicy::early_connection(&connection)?;
        }
        Ok(Self {
            connection,
            _root: root,
            _heap: heap,
            _reservation: reservation,
        })
    }
}

#[cfg(test)]
mod pin_tests {
    use super::*;
    #[test]
    fn absent_index_allows_new_entity_directory_but_not_a_new_index() {
        let old = LegacyPin {
            path: "agents/_index.json".into(),
            root: (1, 2),
            directory: None,
            file: None,
            size: 0,
            sha256: String::new(),
        };
        let mut current = old.clone();
        current.directory = Some((1, 3));
        assert!(old.matches_baseline(&current));
        current.file = Some((1, 4));
        current.size = 2;
        current.sha256 = "a".repeat(64);
        assert!(!old.matches_baseline(&current));
        let present = current.clone();
        current.directory = Some((1, 5));
        assert!(!present.matches_baseline(&current));
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    fn database(version: i64, ledger: &[i64], config: bool) -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)")
            .unwrap();
        for v in ledger {
            conn.execute("INSERT INTO schema_migrations VALUES(?1,0)", [v])
                .unwrap();
        }
        if config {
            conn.execute_batch("CREATE TABLE daemon_config(key TEXT PRIMARY KEY, value TEXT)")
                .unwrap();
        }
        conn.pragma_update(None, "user_version", version).unwrap();
        conn
    }
    #[test]
    fn only_the_exact_schema_or_an_empty_database_is_admitted() {
        let binary = crate::sqlite::migrations::SCHEMA_VERSION as i64;
        let exact: Vec<i64> = (1..=binary).collect();
        assert_eq!(
            admit_schema(&database(binary, &exact, true)).unwrap(),
            Admission::Matching
        );
        let empty = rusqlite::Connection::open_in_memory().unwrap();
        assert_eq!(admit_schema(&empty).unwrap(), Admission::Uninitialised);
        let refused = |conn: rusqlite::Connection| {
            admit_schema(&conn)
                .unwrap_err()
                .downcast_ref::<Refusal>()
                .is_some_and(|r| matches!(r, Refusal::Schema))
        };
        assert!(refused(database(binary + 1, &exact, true)));
        assert!(refused(database(
            binary - 1,
            &exact[..exact.len() - 1],
            true
        )));
        assert!(refused(database(binary, &exact[1..], true)));
        assert!(refused(database(binary, &exact, false)));
        // No version but a populated schema is not an uninitialised destination.
        assert!(refused(database(0, &[], false)));
        let ledgerless = rusqlite::Connection::open_in_memory().unwrap();
        ledgerless
            .pragma_update(None, "user_version", binary)
            .unwrap();
        assert!(refused(ledgerless));
    }
    #[test]
    fn quick_check_requires_the_single_healthy_result() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE synthetic(v INTEGER CHECK(v>0)); INSERT INTO synthetic VALUES(1)",
        )
        .unwrap();
        quick_check(&conn).unwrap();
        conn.execute_batch(
            "PRAGMA ignore_check_constraints=ON; UPDATE synthetic SET v=0; PRAGMA ignore_check_constraints=OFF",
        )
        .unwrap();
        let error = quick_check(&conn).unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Refusal>(),
            Some(Refusal::Integrity)
        ));
    }
}

// Decoding boundary: no seventh path becomes an owned String.
fn bounded_legacy_paths<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    use serde::de::{self, DeserializeSeed, SeqAccess, Visitor};
    struct Path;
    impl<'de> Visitor<'de> for Path {
        type Value = String;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("legacy path")
        }
        fn visit_str<E: de::Error>(self, s: &str) -> Result<String, E> {
            if !LEGACY_PATHS.contains(&s) {
                return Err(E::custom("invalid legacy path"));
            }
            Ok(s.to_owned())
        }
    }
    impl<'de> DeserializeSeed<'de> for Path {
        type Value = String;
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<String, D::Error> {
            d.deserialize_str(self)
        }
    }
    struct Paths;
    impl<'de> Visitor<'de> for Paths {
        type Value = Vec<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("at most six legacy paths")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut paths = Vec::with_capacity(6);
            for _ in 0..6 {
                match seq.next_element_seed(Path)? {
                    Some(path) => paths.push(path),
                    None => return Ok(paths),
                }
            }
            if seq.next_element::<de::IgnoredAny>()?.is_some() {
                return Err(de::Error::custom("too many legacy paths"));
            }
            Ok(paths)
        }
    }
    d.deserialize_seq(Paths)
}
