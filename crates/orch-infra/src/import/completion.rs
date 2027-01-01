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
        // `legacy_files` was bounded above, so an inventory of another length
        // differs without being sorted, and what is sorted is at most six
        // allowlisted paths.
        if paths.len() != self.legacy_files.len() {
            return Err("completion manifest inventory differs");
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
    fn completion_inventory_must_match_in_length_and_paths() {
        let file = |path: &str| LegacyFile {
            path: path.into(),
            size: 1,
            sha256: "a".repeat(64),
        };
        let record = ImportComplete {
            version: 1,
            project_id: "x".into(),
            project_dir_dev: 1,
            project_dir_ino: 2,
            completed_at: 0,
            legacy_files: LEGACY_PATHS.map(String::from).to_vec(),
        };
        let all = LEGACY_PATHS.map(file);
        let mut reversed = all.to_vec();
        reversed.reverse();
        assert!(record.validate("x", &reversed).is_ok());
        let mut extra = reversed.clone();
        extra.extend((0..1000).map(|_| file("state.json")));
        let mut repeated = reversed.clone();
        repeated[0] = repeated[1].clone();
        for files in [&all[..5], &extra[..], &repeated[..]] {
            assert_eq!(
                record.validate("x", files),
                Err("completion manifest inventory differs")
            );
        }
        // A malformed manifest is still named as such, whatever the length.
        extra.push(file("../state.json"));
        assert_eq!(
            record.validate("x", &extra),
            Err("invalid legacy file manifest")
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
const OTHER_COMPLETED_IMPORT: &str = "destination contains another completed import";
const MISSING_PROJECT_DIRECTORY: &str =
    "completed import has no project directory record; import again into a new data directory";

#[derive(Debug)]
enum Refusal {
    Schema,
    Integrity,
    MissingProjectDirectory,
    OtherCompletedImport,
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Schema => INCOMPATIBLE_SCHEMA,
            Self::Integrity => INTEGRITY_FAILED,
            Self::MissingProjectDirectory => MISSING_PROJECT_DIRECTORY,
            Self::OtherCompletedImport => OTHER_COMPLETED_IMPORT,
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

/// Full validation on the caller's transaction, including its latest writes.
pub(crate) fn verify_transaction(
    tx: &rusqlite::Transaction<'_>,
    root: &crate::data_dir::confined::ConfinedDir,
    project: &str,
    budget: &super::memory::Budget,
) -> Result<(), Box<dyn std::error::Error>> {
    verify_transaction_with_window(tx, root, project, budget, None)
}

/// A SQLite out-of-memory refusal anywhere in the checks is latched on `budget`
/// here, once, so the final transaction and the locked snapshot classify it
/// alike whatever the caller does with the returned error.
pub(crate) fn verify_transaction_with_window(
    tx: &rusqlite::Transaction<'_>,
    root: &crate::data_dir::confined::ConfinedDir,
    project: &str,
    budget: &super::memory::Budget,
    window: Option<&crate::sqlite::ImportReadLease<'_>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let result = verify_transaction_checks(tx, root, project, budget, window);
    if let Err(error) = &result {
        crate::sqlite::import_integrity::observe_memory(budget, error.as_ref());
    }
    result
}

fn verify_transaction_checks(
    tx: &rusqlite::Transaction<'_>,
    root: &crate::data_dir::confined::ConfinedDir,
    project: &str,
    budget: &super::memory::Budget,
    window: Option<&crate::sqlite::ImportReadLease<'_>>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(window) = window {
        window.credit(budget)?;
        window.check_objects(tx, project)?;
    }
    super::work::add(super::work::Counter::CompletionChecks, 1);
    quick_check(tx)?;
    if tx
        .prepare("PRAGMA foreign_key_check")?
        .query([])?
        .next()?
        .is_some()
    {
        return Err(Refusal::Integrity.into());
    }
    super::content::verify(tx, root, project)?;
    crate::sqlite::import_integrity::verify_with_window(tx, root, project, budget, window)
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
    read_snapshot(destination, project, false, budget, None, None)
}

#[derive(Debug, thiserror::Error)]
pub enum CompletionError {
    #[error(transparent)]
    Memory(#[from] super::memory::MemoryFailure),
    /// The destination's schema is not the exact one this binary ships.
    #[error("incompatible destination schema")]
    Schema,
    /// A pre-release import finished before the final transaction stored the path.
    #[error("{MISSING_PROJECT_DIRECTORY}")]
    MissingProjectDirectory,
    /// The destination holds the finished import of another project.
    #[error("{OTHER_COMPLETED_IMPORT}")]
    OtherCompletedImport,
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
    read_snapshot(
        destination,
        project,
        false,
        memory.budget(),
        Some(memory),
        None,
    )
    .map_err(|reason| match memory.budget().failure() {
        Some(error) => error.into(),
        None if reason == INCOMPATIBLE_SCHEMA => CompletionError::Schema,
        None if reason == MISSING_PROJECT_DIRECTORY => CompletionError::MissingProjectDirectory,
        None if reason == OTHER_COMPLETED_IMPORT => CompletionError::OtherCompletedImport,
        None => CompletionError::InvalidSnapshot,
    })
}

/// Full native, reference and physical-byte validation in the locked snapshot.
pub fn verify_completion(
    destination: &std::path::Path,
    project: &str,
    budget: &super::memory::Budget,
) -> Result<BudgetedCompletion, String> {
    let found = read_snapshot(destination, project, true, budget, None, None)?;
    if found.completion.is_none() {
        return Err("invalid import completion snapshot".into());
    }
    Ok(found)
}

/// Same terminal walk with exclusive physical capacity retained by this actual
/// blocking worker. A competing/nested reader refuses before opening objects.
pub fn verify_completion_with_window(
    destination: &std::path::Path,
    project: &str,
    budget: &super::memory::Budget,
    window: &crate::sqlite::ImportReadWindow,
) -> Result<BudgetedCompletion, String> {
    let lease = window.borrow(budget).map_err(|e| e.to_string())?;
    let found = read_snapshot(destination, project, true, budget, None, Some(&lease))?;
    if found.completion.is_none() {
        return Err("invalid import completion snapshot".into());
    }
    Ok(found)
}

/// A completion record with the legacy manifests that accompany it.
type Records = (ImportComplete, Vec<LegacyFile>);

/// The completion marker and legacy manifests as persisted, read on `conn`'s own
/// snapshot or transaction. `None` is a destination with no completed import; a
/// marker beside an unfinished one, a second completion or any malformed
/// manifest is an error. Bounded: one marker of at most 4096 bytes and at most
/// six manifest rows are ever materialised.
fn read_records(
    tx: &rusqlite::Connection,
    project: &str,
) -> Result<Option<Records>, Box<dyn std::error::Error>> {
    if let Some(records) = read_own_records(tx, project)? {
        return Ok(Some(records));
    }
    match completion_markers(tx)? {
        0 => Ok(None),
        count => Err(foreign_completion(tx, count)),
    }
}

fn completion_markers(tx: &rusqlite::Connection) -> rusqlite::Result<i64> {
    tx.query_row(
        "SELECT count(*) FROM daemon_config WHERE substr(key,1,16)='import-complete:'",
        [],
        |r| r.get(0),
    )
}

/// `project`'s own completion, without looking at whose the other markers are.
/// `None` is no marker for it that is a value of at most 4096 bytes.
fn read_own_records(
    tx: &rusqlite::Connection,
    project: &str,
) -> Result<Option<Records>, Box<dyn std::error::Error>> {
    use rusqlite::OptionalExtension;
    let value: Option<String> = tx
        .query_row(
            "SELECT value FROM daemon_config WHERE key=?1 AND length(CAST(value AS BLOB))<=4096",
            [ImportComplete::key(project)],
            |r| {
                let value = r
                    .get_ref(0)?
                    .as_str()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                if value.len() > 4096 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok(value.to_owned())
            },
        )
        .optional()?;
    let Some(value) = value else {
        return Ok(None);
    };
    let count = completion_markers(tx)?;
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
}

/// Why `count` completion markers, none of them this project's, refuse a
/// destination. Only one whole completion of another project is named as such.
/// A storage failure while reading it is returned as itself, so the caller can
/// classify it; anything else stays a damaged snapshot.
fn foreign_completion(tx: &rusqlite::Connection, count: i64) -> Box<dyn std::error::Error> {
    let read = || -> Result<bool, Box<dyn std::error::Error>> {
        use rusqlite::OptionalExtension;
        // The key of a valid project id is far shorter than this.
        let key: Option<String> = tx
            .query_row(
                "SELECT key FROM daemon_config WHERE substr(key,1,16)='import-complete:' AND length(CAST(key AS BLOB))<=256",
                [],
                |r| r.get(0),
            )
            .optional()?;
        let prefix = ImportComplete::key("");
        let Some(other) = key.as_deref().and_then(|key| key.strip_prefix(&prefix)) else {
            return Ok(false);
        };
        Ok(read_own_records(tx, other)?.is_some())
    };
    if count == 1 {
        match read() {
            Ok(true) => return Refusal::OtherCompletedImport.into(),
            Err(error) if error.is::<rusqlite::Error>() => return error,
            _ => {}
        }
    }
    "conflicting import markers".into()
}

/// After the final writes and inside the same transaction, the persisted
/// completion metadata must be exactly what this completion meant to write: one
/// completion record naming this project and directory identity, no unfinished
/// marker, and the expected legacy manifests (never `legacy_file_v1` rows the
/// native passes skip). A trigger or fault that damages any of them is refused
/// here, before commit, so the unfinished prefix stays resumable.
pub(crate) fn verify_records(
    tx: &rusqlite::Transaction<'_>,
    project: &str,
    expected: &ImportComplete,
    expected_files: &[LegacyFile],
) -> Result<(), Box<dyn std::error::Error>> {
    let Some((complete, mut files)) = read_records(tx, project)? else {
        return Err(Refusal::Integrity.into());
    };
    // `read_records` returns at most `LEGACY_PATHS.len()` manifests, so after
    // this both sorts are over at most six rows.
    if &complete != expected || files.len() != expected_files.len() {
        return Err(Refusal::Integrity.into());
    }
    let mut wanted = expected_files.to_vec();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    wanted.sort_by(|a, b| a.path.cmp(&b.path));
    if files != wanted {
        return Err(Refusal::Integrity.into());
    }
    Ok(())
}

/// The snapshot owner's metadata, marker, manifest and traversal working set.
/// Keep this guard through the returned completion value's lifetime. The SQLite
/// heap and dynamic WAL index mapping have separate reservations on the ledger.
pub fn reserve_snapshot_working(
    budget: &super::memory::Budget,
) -> Result<super::memory::Reservation, super::memory::MemoryFailure> {
    budget.reserve(super::memory::Mechanism::Orch, 4 * 1024 * 1024)
}

/// Reserve the mapping admitted by the snapshot owner at either measured file
/// lengths or the storage owner's enforced limits. It overlaps the fixed
/// snapshot guard and every hydrated row. Integer divisions retain their order.
pub fn reserve_snapshot_index(
    budget: &super::memory::Budget,
    wal: u64,
    shm: u64,
) -> Result<super::memory::Reservation, super::memory::MemoryFailure> {
    let index = (wal / 512 / 4096)
        .checked_add(2)
        .and_then(|n| n.checked_mul(32768))
        .ok_or_else(|| budget.overflow(super::memory::Mechanism::Log))?;
    budget.reserve(super::memory::Mechanism::Log, shm.max(index))
}

/// Predict with the same WAL/SHM policy enforced by the storage owner.
pub fn reserve_snapshot_index_limit(
    budget: &super::memory::Budget,
) -> Result<super::memory::Reservation, super::memory::MemoryFailure> {
    let (wal, shm) = crate::sqlite::SqliteMemory::snapshot_log_limits();
    reserve_snapshot_index(budget, wal, shm)
}

fn read_snapshot(
    destination: &std::path::Path,
    project: &str,
    integrity: bool,
    budget: &super::memory::Budget,
    memory: Option<&crate::sqlite::SqliteMemory>,
    window: Option<&crate::sqlite::ImportReadLease<'_>>,
) -> Result<BudgetedCompletion, String> {
    // Bounds metadata SQL strings, schema inventory, marker decode, manifests,
    // file descriptors and traversal state, including returned values. SQL's
    // process-wide heap is separately reserved once on this same ledger.
    let reservation = reserve_snapshot_working(budget).map_err(|e| e.to_string())?;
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
    let shm =
        reserve_snapshot_index(budget, wal, length("orch.db-shm")?).map_err(|e| e.to_string())?;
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
        let found = read_records(&tx, project)?;
        if found.is_some() {
            let bound: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
                [crate::sqlite::init::PROJECT_DIRECTORY],
                |row| row.get(0),
            )?;
            if !bound {
                return Err(Refusal::MissingProjectDirectory.into());
            }
        }
        Ok(found)
    };
    let check = |found: Option<_>| -> Result<_, Box<dyn std::error::Error>> {
        // The read snapshot above is closed, so its read mark cannot hold back
        // SQLite's housekeeping. The same guard still excludes every other user.
        if integrity && found.is_some() {
            let _cache = budget.reserve(
                super::memory::Mechanism::Orch,
                crate::sqlite::statement_cache::BYTES,
            )?;
            let mut snapshot = ImportSnapshot::open_with(destination, true, None)?;
            crate::sqlite::statement_cache::enable(&snapshot.connection);
            let tx = snapshot.connection.transaction()?;
            match window {
                Some(window) => verify_transaction_with_window(
                    &tx,
                    &snapshot._root,
                    project,
                    budget,
                    Some(window),
                )?,
                None => verify_transaction(&tx, &snapshot._root, project, budget)?,
            }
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
            crate::sqlite::import_integrity::observe_memory(budget, error.as_ref());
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
    _cache: Option<super::memory::Reservation>,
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
        let cache = memory
            .map(crate::sqlite::statement_cache::reserve)
            .transpose()?;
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
        let path = destination.join("orch.db");
        let connection = if integrity {
            open_integrity_reader(&path)?
        } else {
            rusqlite::Connection::open_with_flags(
                path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?
        };
        connection.pragma_update(None, "mmap_size", 0i64)?;
        connection.pragma_update(None, "temp_store", 2i64)?;
        connection.pragma_update(None, "threads", 0i64)?;
        if memory.is_some() {
            crate::sqlite::heap::HeapPolicy::early_connection(&connection)?;
        }
        if memory.is_some() {
            crate::sqlite::statement_cache::enable(&connection);
        }
        Ok(Self {
            connection,
            _cache: cache,
            _root: root,
            _heap: heap,
            _reservation: reservation,
        })
    }
}

/// Opens an existing database for an integrity check: for writing, because
/// SQLite does not parse CHECK constraints for a read-only handle, and made
/// `query_only` before any other statement. The caller must hold custody of the
/// path and have read the same database through a read-only handle, which
/// refuses a hot rollback journal that this handle would recover.
pub(crate) fn open_integrity_reader(
    path: &std::path::Path,
) -> rusqlite::Result<rusqlite::Connection> {
    let connection = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.pragma_update(None, "query_only", true)?;
    Ok(connection)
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

#[cfg(test)]
mod final_record_tests {
    use super::*;
    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    fn record() -> (ImportComplete, Vec<LegacyFile>) {
        let files = vec![LegacyFile {
            path: "state.json".into(),
            size: 2,
            sha256: HASH.into(),
        }];
        let record = ImportComplete {
            version: 1,
            project_id: "synthetic".into(),
            project_dir_dev: 1,
            project_dir_ino: 2,
            completed_at: 7,
            legacy_files: vec!["state.json".into()],
        };
        (record, files)
    }
    /// The completed prefix the final transaction leaves: the record, the manifests
    /// and no unfinished marker.
    fn completed(record: &ImportComplete, files: &[LegacyFile]) -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE daemon_config(key TEXT PRIMARY KEY, value TEXT, revision INTEGER);
             CREATE TABLE import_manifest(project_id TEXT, entity TEXT, entity_id TEXT, source_sha256 TEXT, imported_at INTEGER);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO daemon_config VALUES(?1,?2,1)",
            (
                ImportComplete::key("synthetic"),
                serde_json::to_string(record).unwrap(),
            ),
        )
        .unwrap();
        for file in files {
            conn.execute(
                "INSERT INTO import_manifest VALUES('synthetic','legacy_file_v1',?1,?2,?3)",
                (file.entity_id().unwrap(), &file.sha256, record.completed_at),
            )
            .unwrap();
        }
        conn
    }
    fn verdict(
        conn: &mut rusqlite::Connection,
        expected: &(ImportComplete, Vec<LegacyFile>),
    ) -> bool {
        let tx = conn.transaction().unwrap();
        verify_records(&tx, "synthetic", &expected.0, &expected.1).is_ok()
    }
    #[test]
    fn persisted_records_must_equal_the_completion_that_was_written() {
        let expected = record();
        let mut healthy = completed(&expected.0, &expected.1);
        assert!(verdict(&mut healthy, &expected));
        let damage = |statement: &str| {
            let mut conn = completed(&expected.0, &expected.1);
            conn.execute_batch(statement).unwrap();
            !verdict(&mut conn, &expected)
        };
        // Absent record: the final insert did not persist.
        assert!(damage("DELETE FROM daemon_config"));
        // A different identity or time that still parses and validates.
        assert!(damage(
            "UPDATE daemon_config SET value=replace(value,'\"project_dir_ino\":2','\"project_dir_ino\":3')"
        ));
        // Unfinished marker beside the record; a second completion.
        assert!(damage(
            "INSERT INTO daemon_config VALUES('import:synthetic','{}',1)"
        ));
        assert!(damage(
            "INSERT INTO daemon_config VALUES('import-complete:v1:other','{}',1)"
        ));
        // Manifests: wrong digest of the right shape, missing, extra, different time.
        assert!(damage(
            "UPDATE import_manifest SET source_sha256=replace(source_sha256,'0','1')"
        ));
        assert!(damage("DELETE FROM import_manifest"));
        assert!(damage(
            "INSERT INTO import_manifest VALUES('synthetic','legacy_file_v1','[\"state.json\",3]','0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',7)"
        ));
        assert!(damage("UPDATE import_manifest SET imported_at=8"));
    }
    #[test]
    fn only_a_whole_completion_of_another_project_is_named() {
        let (record, files) = record();
        let refusal = |statement: &str| {
            let conn = completed(&record, &files);
            conn.execute_batch(statement).unwrap();
            read_records(&conn, "second").unwrap_err().to_string()
        };
        assert_eq!(refusal(""), OTHER_COMPLETED_IMPORT);
        for damage in [
            "UPDATE daemon_config SET value='{}'",
            "DELETE FROM import_manifest",
            "INSERT INTO daemon_config VALUES('import:synthetic','{}',1)",
            "INSERT INTO daemon_config VALUES('import-complete:v1:third','{}',1)",
            "UPDATE daemon_config SET key='import-complete:v0:synthetic'",
        ] {
            assert_ne!(refusal(damage), OTHER_COMPLETED_IMPORT, "{damage}");
        }
    }
    /// A destination on disk, as the locked snapshot opens it, holding the
    /// completed prefix of `synthetic` and then `statement`.
    pub(super) fn destination(statement: &str) -> tempfile::TempDir {
        use std::os::unix::fs::PermissionsExt;
        let (record, files) = record();
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("orch.db");
        let memory = completed(&record, &files);
        memory
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at INTEGER)",
        )
        .unwrap();
        for version in 1..=crate::sqlite::migrations::SCHEMA_VERSION as i64 {
            conn.execute("INSERT INTO schema_migrations VALUES(?1,0)", [version])
                .unwrap();
        }
        conn.pragma_update(
            None,
            "user_version",
            crate::sqlite::migrations::SCHEMA_VERSION as i64,
        )
        .unwrap();
        conn.execute_batch(statement).unwrap();
        drop(conn);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        dir
    }
    #[test]
    fn an_oversized_or_null_completion_marker_is_damaged() {
        for value in ["printf('%4097s','')", "NULL"] {
            let dir = destination(&format!("UPDATE daemon_config SET value={value}"));
            let before = std::fs::read(dir.path().join("orch.db")).unwrap();
            // The marker's own project, and another one that finds it foreign.
            for project in ["synthetic", "second"] {
                let budget = crate::import::memory::Budget::new(Default::default());
                let reason = read_completion_with_budget(dir.path(), project, &budget)
                    .err()
                    .unwrap();
                assert_eq!(
                    reason, "invalid import completion snapshot",
                    "{value} {project}"
                );
                assert_eq!(budget.failure(), None);
            }
            assert_eq!(std::fs::read(dir.path().join("orch.db")).unwrap(), before);
        }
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

#[cfg(test)]
mod snapshot_admission_tests {
    use super::*;
    use crate::import::memory::{Budget, Mechanism};

    #[test]
    fn policy_snapshot_index_overlaps_fixed_and_uses_the_measured_formula() {
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        let fixed = reserve_snapshot_working(&budget).unwrap();
        let (wal, shm) = crate::sqlite::SqliteMemory::snapshot_log_limits();
        let predicted = reserve_snapshot_index_limit(&budget).unwrap();
        let bytes = shm.max((wal / 512 / 4096 + 2) * 32768);
        assert_eq!(predicted.bytes(), bytes);
        assert_eq!(
            budget.remaining().unwrap(),
            before - 4 * 1024 * 1024 - bytes
        );
        drop(predicted);
        let blocked = budget
            .reserve(Mechanism::Orch, budget.remaining().unwrap() - bytes + 1)
            .unwrap();
        assert!(reserve_snapshot_index_limit(&budget).is_err());
        drop(blocked);
        for (wal, shm) in [(0, 0), (512 * 4096, 0), (0, bytes + 1)] {
            let guard = reserve_snapshot_index(&budget, wal, shm).unwrap();
            assert_eq!(guard.bytes(), shm.max((wal / 512 / 4096 + 2) * 32768));
        }
        drop(fixed);
        assert_eq!(budget.remaining().unwrap(), before);
    }
}

#[cfg(test)]
pub(crate) mod classification_tests {
    //! A SQLite out-of-memory refusal is a memory failure on the invocation's
    //! ledger, in the final transaction as in the locked snapshot; any other
    //! validation refusal is ordinary and latches nothing. Either refuses with
    //! content-free text. Synthetic data only.
    use super::*;
    use crate::import::memory::{Budget, Mechanism};

    /// Reading another project's completion is the only step here that touches
    /// `import_manifest`, so a view there starves exactly that read.
    fn foreign_completion_nomem_is_a_memory_failure() {
        let dir = super::final_record_tests::destination(
            "DROP TABLE import_manifest;
             CREATE VIEW import_manifest(project_id,entity,entity_id,source_sha256,imported_at) AS
             SELECT 'synthetic','legacy_file_v1',hex(zeroblob(10000000)),'',7;",
        );
        let before = std::fs::read(dir.path().join("orch.db")).unwrap();
        rusqlite::Connection::open_in_memory()
            .unwrap()
            .pragma_update(None, "hard_heap_limit", 1_048_576i64)
            .unwrap();
        let budget = Budget::new(Default::default());
        assert!(read_completion_with_budget(dir.path(), "second", &budget).is_err());
        assert_eq!(
            budget.failure().map(|failure| failure.mechanism),
            Some(Mechanism::SqliteHeap)
        );
        assert_eq!(std::fs::read(dir.path().join("orch.db")).unwrap(), before);
    }

    /// The NOMEM checks. SQLite's heap cap is process-wide and only lowers,
    /// so the one fresh child that already probes it
    /// (`import_integrity::tests::sqlite_heap_refusals_survive_transparent_native_error_wrappers`)
    /// runs this last; calling it anywhere else would starve the whole suite.
    pub(crate) fn sqlite_nomem_is_a_memory_failure_at_both_sites() {
        use std::os::unix::fs::PermissionsExt;
        // First: the checks below leave a cap that no read survives.
        foreign_completion_nomem_is_a_memory_failure();
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let root = crate::data_dir::confined::ConfinedDir::open(dir.path()).unwrap();
        {
            let conn = rusqlite::Connection::open(dir.path().join("orch.db")).unwrap();
            conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES('secret-stored-value');")
                .unwrap();
        }
        let mut conn = rusqlite::Connection::open(dir.path().join("p.db")).unwrap();
        conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES(1);")
            .unwrap();
        let tx = conn.transaction().unwrap();
        tx.pragma_update(None, "hard_heap_limit", 1i64).unwrap();

        // Final transaction: the caller discards the error, so the ledger is
        // where the classification must already be.
        let budget = Budget::new(Default::default());
        let error = verify_transaction(&tx, &root, "synthetic", &budget).unwrap_err();
        assert_eq!(
            budget.failure().map(|failure| failure.mechanism),
            Some(Mechanism::SqliteHeap)
        );
        assert!(error.downcast_ref::<Refusal>().is_none());

        // Locked snapshot: classified the same way, with the fixed refusal text.
        let budget = Budget::new(Default::default());
        let reason = match verify_completion(dir.path(), "synthetic", &budget) {
            Ok(_) => panic!("a starved snapshot must refuse"),
            Err(reason) => reason,
        };
        assert_eq!(
            budget.failure().map(|failure| failure.mechanism),
            Some(Mechanism::SqliteHeap)
        );
        assert!(!reason.contains("secret-stored-value"), "{reason}");
    }

    #[test]
    fn ordinary_validation_refusal_is_not_a_memory_failure_and_is_content_free() {
        let dir = tempfile::tempdir().unwrap();
        let root = crate::data_dir::confined::ConfinedDir::open(dir.path()).unwrap();
        let mut conn = rusqlite::Connection::open(dir.path().join("p.db")).unwrap();
        // A dangling foreign key carrying a recognisable stored value.
        conn.execute_batch(
            "PRAGMA foreign_keys = OFF; \
             CREATE TABLE parent(id PRIMARY KEY); \
             CREATE TABLE child(p REFERENCES parent(id)); \
             INSERT INTO child VALUES('secret-stored-value');",
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        let budget = Budget::new(Default::default());
        let error = verify_transaction(&tx, &root, "synthetic", &budget).unwrap_err();
        assert_eq!(budget.failure(), None);
        assert!(matches!(
            error.downcast_ref::<Refusal>(),
            Some(Refusal::Integrity)
        ));
        assert!(!error.to_string().contains("secret-stored-value"));
        assert!(!format!("{error:?}").contains("secret-stored-value"));
    }
}
