//! Offline stopped vacuum. No daemon, protocol operation or storage handle
//! escapes, and no command is registered.

use orch_infra::data_dir::{Holder, LockKind};
use orch_infra::sqlite::VacuumPlace as StoragePlace;
use orch_proto::error::exit;
use std::path::PathBuf;

/// Environment choices are captured by the CLI before entering the operation.
pub struct VacuumPlace {
    /// The project directory.
    pub project: PathBuf,
    pub data_home: PathBuf,
    /// `ORCH_DATA_DIR`, when set.
    pub data_dir: Option<PathBuf>,
}

/// How one vacuum ended.
#[derive(Debug)]
pub struct VacuumOutcome {
    pub exit_code: u8,
    /// The free space was measured and is too small.
    pub quota_exceeded: bool,
    pub detail: String,
}

/// R79 under AP7, in one process with no daemon. The caller has refused an
/// agent context. It blocks until the database is rebuilt or refused.
pub fn vacuum_offline(place: VacuumPlace) -> VacuumOutcome {
    let project = match std::fs::canonicalize(&place.project) {
        Ok(project) => project,
        Err(error) => {
            return ended(
                exit::GENERAL,
                false,
                format!("cannot resolve the project directory: {error}"),
            );
        }
    };
    let holder = Holder {
        kind: LockKind::Vacuum,
        pid: std::process::id(),
        started_at: orch_core::clock::Clock::now_iso(&orch_infra::clock::SystemClock),
        binary_version: env!("CARGO_PKG_VERSION").into(),
        executable: "orch db vacuum".into(),
    };
    let at = StoragePlace {
        project: &project,
        data_home: &place.data_home,
        data_dir: place.data_dir.as_deref(),
        holder: &holder,
    };
    match orch_infra::sqlite::vacuum_offline(&at) {
        Ok(()) => ended(0, false, "the database is rebuilt".into()),
        Err(refusal) => ended(
            refusal.exit_code(),
            refusal.quota_exceeded(),
            refusal.to_string(),
        ),
    }
}

fn ended(exit_code: i32, quota_exceeded: bool, detail: String) -> VacuumOutcome {
    VacuumOutcome {
        exit_code: u8::try_from(exit_code).unwrap_or(1),
        quota_exceeded,
        detail,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_infra::data_dir::DataDir;
    use orch_infra::sqlite::{
        ConnectionHandle, ConnectionRole, Synchronous, migrations::migrate, open_connection,
    };
    use std::fs;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::path::Path;

    fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    /// An invented project with a stopped data directory. The rows are out of
    /// key order, so that a rebuild that reordered them would show.
    struct Project {
        base: PathBuf,
        _temp: tempfile::TempDir,
    }

    impl Project {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("a temporary directory");
            let base = temp.path().canonicalize().expect("its canonical path");
            let project = base.join("project");
            fs::create_dir(&project).expect("a synthetic project");
            let pointer = project.join(".orch-project");
            fs::write(&pointer, b"p\n").expect("the pointer");
            fs::set_permissions(&pointer, fs::Permissions::from_mode(0o600))
                .expect("the pointer's mode");
            let fixture = Self { base, _temp: temp };
            fixture.live(|data, conn| {
                migrate(data, conn).expect("the schema");
                conn.execute_batch(
                    "INSERT INTO daemon_config(key,value,revision) VALUES('b-key','second',1);
                     INSERT INTO daemon_config(key,value,revision) VALUES('a-key','first',1);",
                )
                .expect("synthetic rows");
            });
            fixture
        }

        fn data(&self) -> PathBuf {
            self.base.join("data")
        }

        fn database(&self) -> PathBuf {
            self.data().join("orch.db")
        }

        fn live<T>(&self, work: impl FnOnce(&DataDir, &mut ConnectionHandle<'_>) -> T) -> T {
            let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
            let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("a writer");
            work(&data, &mut conn)
        }

        fn rows(&self) -> Vec<(i64, String, String)> {
            self.live(|_, conn| {
                conn.prepare("SELECT rowid,key,value FROM daemon_config ORDER BY rowid")
                    .expect("the read")
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .expect("the rows")
                    .map(|row| row.expect("a row"))
                    .collect()
            })
        }

        fn place(&self) -> VacuumPlace {
            VacuumPlace {
                project: self.base.join("project"),
                data_home: self.base.join("home"),
                data_dir: Some(self.data()),
            }
        }
    }

    fn inode(path: &Path) -> u64 {
        fs::metadata(path).expect("the database").ino()
    }

    #[test]
    fn a_stopped_project_is_rebuilt_with_every_row_in_order() {
        let project = Project::new();
        let rows = project.rows();
        let before = inode(&project.database());

        let outcome = vacuum_offline(project.place());

        assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
        assert!(!outcome.quota_exceeded);
        assert_ne!(inode(&project.database()), before, "a new file is in place");
        assert_eq!(project.rows(), rows);
    }

    #[test]
    fn a_held_directory_keeps_the_lock_status_and_names_the_holder() {
        let project = Project::new();
        let before = inode(&project.database());
        let _held = DataDir::acquire(&project.data(), &holder()).expect("the data directory");

        let outcome = vacuum_offline(project.place());

        assert_eq!(outcome.exit_code, 4, "{}", outcome.detail);
        assert!(!outcome.quota_exceeded);
        assert!(outcome.detail.contains("held by"), "{}", outcome.detail);
        assert_eq!(inode(&project.database()), before);
    }

    /// The database is made larger than any test filesystem has free. The
    /// added length is a hole, so it takes no space.
    #[test]
    fn too_little_free_space_is_quota_exceeded_and_changes_nothing() {
        let project = Project::new();
        let file = fs::OpenOptions::new()
            .write(true)
            .open(project.database())
            .expect("the database");
        file.set_len(8 << 40).expect("a sparse database");
        drop(file);
        let before = inode(&project.database());

        let outcome = vacuum_offline(project.place());

        assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
        assert!(outcome.quota_exceeded, "{}", outcome.detail);
        assert!(
            outcome.detail.starts_with("quota_exceeded: "),
            "{}",
            outcome.detail
        );
        assert_eq!(inode(&project.database()), before);
        assert_eq!(
            fs::metadata(project.database())
                .expect("the database")
                .len(),
            8 << 40
        );
    }

    #[test]
    fn an_absent_project_is_refused_and_nothing_is_created() {
        let temp = tempfile::tempdir().expect("a temporary directory");

        let outcome = vacuum_offline(VacuumPlace {
            project: temp.path().join("project"),
            data_home: temp.path().join("home"),
            data_dir: None,
        });

        assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
        assert_eq!(temp.path().read_dir().expect("the fixture").count(), 0);
    }
}
