//! The canonical project directory seeded by SQLite init (R34).
use super::daemon::Evidence;
use super::*;
use crate::sqlite::init::PROJECT_DIRECTORY;
use rusqlite::{OptionalExtension, Transaction, params};
use std::path::{Component, Path, PathBuf};

// Linux leaves one byte for the NUL terminator in a 4 KiB path argument.
const PATH_BYTES: usize = 4095;

#[derive(PartialEq, Eq)]
struct Directory {
    path: String,
    revision: i64,
}

impl SqliteStorage {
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
}
