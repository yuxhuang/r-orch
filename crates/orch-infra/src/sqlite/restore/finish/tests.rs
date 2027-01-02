//! Invented data only. The members are plain bytes, which step 5 never gives to
//! SQLite, and the real swap moves them. One case takes a real backup through
//! staging, the swap and this step.
use super::super::{
    Confirmation, Generations, Preconditions, Staged, stage,
    swap::{Record, swap},
};
use super::*;
use crate::{
    blob::BlobHash,
    data_dir::{
        Holder, LockKind,
        backup::restore::{Entry, Kind},
        stopped::{Database, StoppedGuard, tests::snapshot},
    },
    sqlite::{
        ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous, backup,
        migrations::{SCHEMA_VERSION, migrate},
        open_connection,
    },
};
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    sync::Arc,
};

const STAGING: &str = "restore-staging-0123456789abcdef0123456789abcdef";
const PRE_RESTORE: &str = "pre-restore-20260101T000000.000000000Z";
const GENERATION_ID: &str = "synthetic-generation2";
const STAGED_DATABASE: &[u8] = b"staged database";

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, PermissionsExt::from_mode(0o600)).unwrap();
}

fn private_dirs(path: &Path) {
    fs::create_dir_all(path).unwrap();
    fs::set_permissions(path, PermissionsExt::from_mode(0o700)).unwrap();
}

/// A data directory after a completed swap, its marker standing.
struct Swapped {
    temp: tempfile::TempDir,
    data: DataDir,
}

impl Swapped {
    fn new(kind: Kind) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
        let root = data.database_path().parent().unwrap().to_owned();
        for name in ["orch.db", "orch.db-wal", "orch.db-shm", "generation"] {
            private(&root.join(name), format!("replaced {name}").as_bytes());
        }
        for name in ["blobs", "repos", "spool"] {
            private(&root.join(name).join("replaced"), name.as_bytes());
        }
        let staging = root.join(STAGING);
        private_dirs(&staging);
        private(&staging.join("orch.db"), STAGED_DATABASE);
        private(&staging.join("generation"), GENERATION_ID.as_bytes());
        private_dirs(&staging.join("spool"));
        if kind == Kind::Full {
            for name in ["blobs", "repos"] {
                private_dirs(&staging.join(name));
                private(&staging.join(name).join("staged"), name.as_bytes());
            }
        }
        private_dirs(&root.join("backups").join(PRE_RESTORE));

        let unread = ConfinedDir::open(temp.path()).unwrap();
        let pre = Preconditions {
            backup: &unread,
            kind,
            schema_version: 0,
            files: &[],
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: true,
            space_checked: true,
            generations: Generations {
                replaced_file: 0,
                replaced_database: 0,
                backup: 0,
            },
            project_directory: None,
        };
        let record = Record {
            backup: "synthetic-backup",
            manifest_sha256: &"ab".repeat(32),
            destination_sha256: &"12".repeat(32),
            confirmation: Confirmation::Yes,
        };
        let staged = Staged {
            directories: crate::sqlite::restore::StageDirectories::fixture(
                data.root(),
                STAGING,
                PRE_RESTORE,
            ),
            directory: STAGING.into(),
            pre_restore: PRE_RESTORE.into(),
            number: 1,
            generation: GENERATION_ID.into(),
            lineage: "cd".repeat(16),
            database_sha256: BlobHash::of(STAGED_DATABASE).to_string(),
            ended: Vec::new(),
        };
        swap(&data, &pre, &record, &staged).unwrap();
        Self { temp, data }
    }

    fn root(&self) -> PathBuf {
        self.temp.path().join("data")
    }

    fn replaced(&self) -> PathBuf {
        self.root().join("backups").join(PRE_RESTORE)
    }

    fn marker(&self) -> PathBuf {
        self.root().join(marker::NAME)
    }

    /// Change one field's text in the standing marker.
    fn rewrite_marker(&self, from: &str, to: &str) {
        let text = fs::read_to_string(self.marker()).unwrap();
        assert!(text.contains(from), "{text}");
        private(&self.marker(), text.replace(from, to).as_bytes());
    }

    /// Finish, naming each step and failing the one numbered `failing`.
    fn traced(&self, failing: Option<usize>) -> (Result<()>, Vec<String>) {
        let mut trace = Vec::new();
        let result = finish_at(&self.data, &mut |step| {
            trace.push(self.label(&step));
            if failing == Some(trace.len() - 1) {
                return Err(io::Error::other("synthetic stop"));
            }
            Ok(())
        });
        (result, trace)
    }

    fn label(&self, step: &Step<'_>) -> String {
        match step {
            Step::RemoveStaging => "remove staging".into(),
            Step::RemoveMarker => "remove marker".into(),
            Step::Sync(fd) => {
                let held = nix::sys::stat::fstat(fd).unwrap().st_ino;
                let name = [(self.root(), "root"), (self.replaced(), "replaced")]
                    .into_iter()
                    .find(|(path, _)| fs::metadata(path).unwrap().ino() == held)
                    .map_or("another", |(_, name)| name);
                format!("sync {name}")
            }
        }
    }
}

const WHOLE: [&str; 6] = [
    "sync replaced",
    "sync root",
    "remove staging",
    "sync root",
    "remove marker",
    "sync root",
];

/// The live members and the replaced ones, as step 5 must leave both.
fn assert_installed(swapped: &Swapped, kind: Kind) {
    let (root, replaced) = (swapped.root(), swapped.replaced());
    let read = |path: PathBuf| fs::read(path).unwrap();
    assert_eq!(read(root.join("orch.db")), STAGED_DATABASE);
    assert_eq!(read(root.join("generation")), GENERATION_ID.as_bytes());
    assert!(!root.join("spool/replaced").exists());
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "generation"] {
        assert_eq!(
            read(replaced.join(name)),
            format!("replaced {name}").as_bytes()
        );
    }
    assert_eq!(read(replaced.join("spool/replaced")), b"spool");
    for name in ["orch.db-wal", "orch.db-shm", STAGING] {
        assert!(!root.join(name).exists(), "{name}");
    }
    for name in ["blobs", "repos"] {
        if kind == Kind::Full {
            assert_eq!(read(root.join(name).join("staged")), name.as_bytes());
            assert_eq!(read(replaced.join(name).join("replaced")), name.as_bytes());
        } else {
            assert_eq!(read(root.join(name).join("replaced")), name.as_bytes());
            assert!(!replaced.join(name).exists(), "{name}");
        }
    }
}

#[test]
fn a_full_restore_is_finished_with_the_marker_removed_last() {
    let swapped = Swapped::new(Kind::Full);
    let (result, trace) = swapped.traced(None);
    result.unwrap();
    assert_eq!(trace, WHOLE);
    assert!(!swapped.marker().exists());
    assert_installed(&swapped, Kind::Full);
}

#[test]
fn a_database_only_restore_is_finished_with_its_kept_members_in_place() {
    let swapped = Swapped::new(Kind::DatabaseOnly);
    finish(&swapped.data).unwrap();
    assert!(!swapped.marker().exists());
    assert_installed(&swapped, Kind::DatabaseOnly);
}

type Change = fn(&Swapped);

#[test]
fn a_check_that_fails_changes_nothing_and_keeps_the_marker() {
    let cases: [(&str, Kind, Change, &str); 21] = [
        (
            "no marker",
            Kind::Full,
            |s| fs::remove_file(s.marker()).unwrap(),
            "no marker of an unfinished restore stands",
        ),
        (
            "an archive import's marker",
            Kind::Full,
            |s| s.rewrite_marker("\"format\":1", "\"format\":2"),
            "an archive import's",
        ),
        (
            "a newer marker",
            Kind::Full,
            |s| s.rewrite_marker("\"format\":1", "\"format\":9"),
            "a newer orch wrote it",
        ),
        (
            "a marker of an abandonment",
            Kind::Full,
            |s| s.rewrite_marker("\"forward\"", "\"back\""),
            "the marker's direction is back",
        ),
        (
            "a marker that is a link",
            Kind::Full,
            |s| {
                let aside = s.temp.path().join("marker");
                fs::rename(s.marker(), &aside).unwrap();
                symlink(aside, s.marker()).unwrap();
            },
            "symbolic link refused",
        ),
        (
            "no staging directory",
            Kind::Full,
            |s| fs::remove_dir(s.root().join(STAGING)).unwrap(),
            STAGING,
        ),
        (
            "a member not moved in",
            Kind::Full,
            |s| fs::rename(s.root().join("spool"), s.root().join(STAGING).join("spool")).unwrap(),
            "is left in the staging directory",
        ),
        (
            "a log at a live name",
            Kind::Full,
            |s| private(&s.root().join("orch.db-wal"), b"planted"),
            "unexpected placement for orch.db-wal",
        ),
        (
            "an index not moved aside",
            Kind::Full,
            |s| {
                let name = "orch.db-shm";
                fs::rename(s.replaced().join(name), s.root().join(name)).unwrap();
            },
            "orch.db-shm is live beside installed",
        ),
        (
            "a replaced member gone",
            Kind::Full,
            |s| fs::remove_file(s.replaced().join("orch.db")).unwrap(),
            "unexpected placement for orch.db",
        ),
        (
            "a staged member gone",
            Kind::Full,
            |s| fs::remove_file(s.root().join("generation")).unwrap(),
            "unexpected placement for generation",
        ),
        (
            "another name aside",
            Kind::Full,
            |s| private(&s.replaced().join("other"), b"planted"),
            "unexpected name in pre-restore",
        ),
        (
            "a link aside",
            Kind::Full,
            |s| {
                let aside = s.replaced().join("orch.db-wal");
                fs::remove_file(&aside).unwrap();
                symlink(s.temp.path(), aside).unwrap();
            },
            "symbolic link refused",
        ),
        (
            "a link at a live name",
            Kind::Full,
            |s| {
                let aside = s.temp.path().join("spool");
                fs::rename(s.root().join("spool"), &aside).unwrap();
                symlink(aside, s.root().join("spool")).unwrap();
            },
            "symbolic link refused",
        ),
        (
            "another database",
            Kind::Full,
            |s| private(&s.root().join("orch.db"), b"staged databasf"),
            "orch.db does not hash",
        ),
        (
            "a database with a second name",
            Kind::Full,
            |s| fs::hard_link(s.root().join("orch.db"), s.temp.path().join("second")).unwrap(),
            "multiple hard links refused",
        ),
        (
            "another generation",
            Kind::Full,
            |s| private(&s.root().join("generation"), b"synthetic-generation3"),
            "does not hold the marker's generation",
        ),
        (
            "a generation with a line end",
            Kind::Full,
            |s| private(&s.root().join("generation"), b"synthetic-generation2\n"),
            "holds no generation",
        ),
        (
            "a kept member aside",
            Kind::DatabaseOnly,
            |s| private_dirs(&s.replaced().join("blobs")),
            "unexpected placement for blobs",
        ),
        (
            "a kept member in staging",
            Kind::DatabaseOnly,
            |s| private_dirs(&s.root().join(STAGING).join("repos")),
            "is left in the staging directory",
        ),
        (
            "a log at a live name of a database-only restore",
            Kind::DatabaseOnly,
            |s| private(&s.root().join("orch.db-shm"), b"planted"),
            "unexpected placement for orch.db-shm",
        ),
    ];
    for (case, kind, change, expected) in cases {
        let swapped = Swapped::new(kind);
        change(&swapped);
        let before = snapshot(swapped.temp.path());
        let (result, trace) = swapped.traced(None);
        let error = result.expect_err(case).to_string();
        assert!(error.contains(expected), "{case}: {error}");
        assert!(trace.is_empty(), "{case}: {trace:?}");
        assert_eq!(snapshot(swapped.temp.path()), before, "{case}");
    }
}

#[test]
fn a_failed_step_stops_there_and_only_the_last_one_leaves_no_marker() {
    for stop in 0..WHOLE.len() {
        let swapped = Swapped::new(Kind::Full);
        let before = snapshot(&swapped.root());
        let (result, trace) = swapped.traced(Some(stop));
        let error = result.unwrap_err().to_string();
        assert!(error.contains("synthetic stop"), "{stop}: {error}");
        assert_eq!(trace, WHOLE[..=stop], "{stop}");
        let staging_stands = swapped.root().join(STAGING).exists();
        assert_eq!(staging_stands, stop <= 2, "{stop}");
        assert_eq!(swapped.marker().exists(), stop < 5, "{stop}");
        assert_eq!(error.contains("may not be durable"), stop == 5, "{stop}");
        if staging_stands {
            // Nothing was changed, so the step can be run again.
            assert_eq!(snapshot(&swapped.root()), before, "{stop}");
            finish(&swapped.data).unwrap();
            assert!(!swapped.marker().exists(), "{stop}");
        } else {
            // With staging gone it is for `--continue`, and with the marker
            // gone nothing is left to finish.
            let left = snapshot(&swapped.root());
            let again = finish(&swapped.data).unwrap_err().to_string();
            let expected = if stop < 5 {
                STAGING
            } else {
                "no marker of an unfinished restore stands"
            };
            assert!(again.contains(expected), "{stop}: {again}");
            assert_eq!(snapshot(&swapped.root()), left, "{stop}");
        }
        assert_no_member_moved_back(&swapped, stop);
    }
}

/// No stop of this step moves a member.
fn assert_no_member_moved_back(swapped: &Swapped, stop: usize) {
    assert_eq!(
        fs::read(swapped.root().join("orch.db")).unwrap(),
        STAGED_DATABASE,
        "{stop}"
    );
    assert_eq!(
        fs::read(swapped.replaced().join("orch.db")).unwrap(),
        b"replaced orch.db",
        "{stop}"
    );
}

#[test]
fn a_marker_put_in_place_of_the_one_read_stays() {
    let swapped = Swapped::new(Kind::Full);
    let mut replaced = false;
    let error = finish_at(&swapped.data, &mut |step| {
        if matches!(step, Step::RemoveMarker) {
            fs::rename(swapped.marker(), swapped.temp.path().join("read")).unwrap();
            private(&swapped.marker(), b"another");
            replaced = true;
        }
        Ok(())
    })
    .unwrap_err()
    .to_string();
    assert!(replaced);
    assert!(
        error.contains("the marker changed after it was read"),
        "{error}"
    );
    assert_eq!(fs::read(swapped.marker()).unwrap(), b"another");
}

/// The daemon's and the offline commands' admission refuses while the marker
/// stands.
#[test]
fn a_finished_restore_is_admitted_again() {
    for finished in [false, true] {
        let swapped = Swapped::new(Kind::Full);
        if finished {
            finish(&swapped.data).unwrap();
        }
        let root = swapped.root();
        let Swapped { temp: _temp, data } = swapped;
        drop(data);
        let admitted = StoppedGuard::acquire(&root)
            .unwrap()
            .admit(&holder(), Database::Required);
        assert_eq!(admitted.is_ok(), finished, "{admitted:?}");
    }
}

fn text(database: &Path, sql: &str) -> String {
    let conn = rusqlite::Connection::open(database).unwrap();
    conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// What staging hashed is what step 5 finds at the live name, and the storage
/// then opens there on the backup's state.
#[tokio::test]
async fn a_real_backup_is_staged_swapped_finished_and_opened_again() {
    let temp = tempfile::tempdir().unwrap();
    let data = Arc::new(DataDir::acquire(&temp.path().join("data"), &holder()).unwrap());
    let database = data.database_path();
    let writer = || open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let mut conn = writer();
    migrate(&data, &mut conn).unwrap();
    conn.execute("INSERT INTO projects VALUES (?1,?1,?1,'active',0,1)", ["p"])
        .unwrap();
    drop(conn);
    let open = || SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    open().close().await.unwrap();
    let copy = backup::copy(
        &data,
        &DeletionExclusion::default(),
        "p",
        "synthetic-generation1",
    )
    .unwrap();
    writer()
        .execute(
            "INSERT INTO projects VALUES (?1,?1,?1,'active',0,1)",
            ["later"],
        )
        .unwrap();

    let directory = database.with_file_name("backups").join(&copy.directory);
    let listed: Vec<_> = copy
        .files
        .iter()
        .map(|file| serde_json::json!({"name":file.name,"size":file.size,"sha256":file.sha256}))
        .collect();
    let manifest = serde_json::to_vec(
        &serde_json::json!({"kind":"full","schema_version":SCHEMA_VERSION,"files":listed}),
    )
    .unwrap();
    private(&directory.join("manifest.json"), &manifest);
    let files: Vec<_> = copy
        .files
        .iter()
        .map(|file| Entry {
            name: &file.name,
            size: file.size,
            sha256: &file.sha256,
        })
        .collect();
    let backup = ConfinedDir::open(&directory).unwrap();
    let pre = Preconditions {
        backup: &backup,
        kind: Kind::Full,
        schema_version: SCHEMA_VERSION as u32,
        files: &files,
        task_ids_and_workspaces_checked: true,
        no_recorded_process_alive: true,
        confirmed: true,
        space_checked: true,
        generations: Generations {
            replaced_file: 0,
            replaced_database: 0,
            backup: 1,
        },
        project_directory: None,
    };
    let staged = stage(&data, &pre, 1_767_225_600_000).unwrap();
    let record = Record {
        backup: &copy.directory,
        manifest_sha256: &BlobHash::of(&manifest).to_string(),
        destination_sha256: &"12".repeat(32),
        confirmation: Confirmation::Typed,
    };
    swap(&data, &pre, &record, &staged).unwrap();
    finish(&data).unwrap();

    open().close().await.unwrap();
    let restored = |sql| text(&database, sql);
    assert_eq!(restored("SELECT group_concat(id) FROM projects"), "p");
    assert_eq!(
        restored("SELECT value FROM daemon_config WHERE key='lineage'"),
        staged.lineage
    );
    assert_eq!(
        restored("SELECT value FROM daemon_config WHERE key='generation'"),
        staged.generation
    );
}
