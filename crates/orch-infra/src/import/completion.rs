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

/// Read one consistent completion/manifest snapshot under the caller's existing
/// offline destination guard. This opens no writer and performs no migration.
pub fn read_completion(
    destination: &std::path::Path,
    project: &str,
    _scratch: &std::path::Path,
) -> Result<Option<(ImportComplete, Vec<LegacyFile>)>, String> {
    let memory = crate::sqlite::SqliteMemory::new(super::memory::Budget::new(Default::default()))
        .map_err(|_| "invalid import completion snapshot".to_string())?;
    read_completion_with_memory(destination, project, &memory)
        .map(|result| result.completion)
        .map_err(|_| "invalid import completion snapshot".into())
}

#[derive(Debug, thiserror::Error)]
pub enum CompletionError {
    #[error(transparent)]
    Memory(#[from] super::memory::MemoryFailure),
    #[error("invalid import completion snapshot")]
    InvalidSnapshot,
}
/// Retain this owner while using the returned strings and manifest vector.
pub struct BudgetedCompletion {
    pub completion: Option<(ImportComplete, Vec<LegacyFile>)>,
    _reservation: super::memory::Reservation,
}
/// Same locked snapshot as `read_completion`, using the invocation's context.
pub fn read_completion_with_memory(
    destination: &std::path::Path,
    project: &str,
    memory: &crate::sqlite::SqliteMemory,
) -> Result<BudgetedCompletion, CompletionError> {
    use rusqlite::OptionalExtension;
    // Raw marker <=4096, decoded marker <=4096, serde transient <=4096;
    // at most LEGACY_PATHS manifest tuples with <=128-byte id and 64-byte hash,
    // including Vec reallocation overlap and validation's bounded clones.
    let bytes = 3 * 4096 + LEGACY_PATHS.len() * (2 * std::mem::size_of::<LegacyFile>() + 4 * 256);
    let reservation = memory
        .budget()
        .reserve(super::memory::Mechanism::Orch, bytes as u64)?;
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
        let mut snapshot = ImportSnapshot::open_with_memory(destination, memory)?;
        let tx = snapshot.connection.transaction()?;
        let table: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='daemon_config')", [], |r|r.get(0))?;
        if !table {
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
    match read() {
        Ok(completion) => Ok(BudgetedCompletion {
            completion,
            _reservation: reservation,
        }),
        Err(error) => {
            if let Some(error) = error.downcast_ref::<rusqlite::Error>()
                && error.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory)
            {
                return Err(memory.budget().opaque_heap_failure().into());
            }
            if let Some(error) = error.downcast_ref::<crate::sqlite::SqliteError>() {
                memory.observe(error);
            }
            match memory.budget().failure() {
                Some(error) => Err(error.into()),
                None => Err(CompletionError::InvalidSnapshot),
            }
        }
    }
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
    _heap: crate::sqlite::heap::HeapPolicy,
    _reservation: super::memory::Reservation,
}
impl ImportSnapshot {
    pub(crate) fn open_with_memory(
        destination: &std::path::Path,
        memory: &crate::sqlite::SqliteMemory,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
        use nix::sys::stat::fstat;
        let bytes = destination
            .as_os_str()
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(std::mem::size_of::<Self>()))
            .ok_or_else(|| memory.budget().overflow(super::memory::Mechanism::Orch))?;
        let reservation = memory
            .budget()
            .reserve(super::memory::Mechanism::Orch, bytes as u64)?;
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
        memory.admit(&root)?;
        let heap = crate::sqlite::heap::HeapPolicy::install_with_memory(memory)?;
        let connection = rusqlite::Connection::open_with_flags(
            destination.join("orch.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        crate::sqlite::heap::HeapPolicy::early_connection(&connection)?;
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
