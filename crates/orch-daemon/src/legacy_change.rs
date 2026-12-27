//! R121 at a start: the 1.0 state that a finished import recorded must not have
//! changed since. [`check`] is what a caller hands to the joined build, which
//! asks it before anything is recovered. It writes nothing. Inactive: no
//! production start calls it.

use std::path::PathBuf;

use orch_core::{
    clock::iso_from_epoch_ms,
    error::{Error, Result},
};
use orch_infra::import::{
    completion::{ImportComplete, LegacyFile},
    preflight::changed_legacy_files,
};

/// Refuses a start of the project in `root` when a file that `imported` recorded
/// has another size or content now. A database with no import starts, and a
/// recorded file that is gone is no difference. A file that cannot be compared
/// refuses, since that is no answer.
pub async fn check(
    root: PathBuf,
    imported: Option<(ImportComplete, Vec<LegacyFile>)>,
) -> Result<()> {
    let Some((complete, files)) = imported else {
        return Ok(());
    };
    let at = iso_from_epoch_ms(complete.completed_at);
    let compared = tokio::task::spawn_blocking(move || changed_legacy_files(&root, &files))
        .await
        .map_err(|_| Error::other("the comparison of the 1.0 files was lost"))?;
    match compared {
        Ok(changed) if changed.is_empty() => Ok(()),
        Ok(changed) => {
            let changed: Vec<String> = changed
                .iter()
                .map(|path| format!(".orchestry/{path}"))
                .collect();
            Err(refused(format!(
                "the 1.0 state changed after the import of {at}, so the two histories may have \
                 parted. Changed: {}",
                changed.join(", ")
            )))
        }
        Err(error) => Err(refused(format!(
            "cannot compare the 1.0 state with the import of {at}: {error}"
        ))),
    }
}

/// `why`, and how far a start refused here got. It cannot say that nothing
/// changed: the database is open by now.
fn refused(why: String) -> Error {
    Error::other(format!(
        "{why}. The start stopped before recovery. Opening the database may already have \
         migrated it; a migration keeps a copy from before it and saves dispatch off."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::{path::Path, time::SystemTime};

    const IMPORTED_AT: i64 = 1_700_000_000_000;
    const IMPORTED_AT_TEXT: &str = "2023-11-14T22:13:20.000Z";
    /// The recorded files of the invented project, in the order of the record.
    const FILES: [(&str, &str); 3] = [
        ("agents/_index.json", "[]"),
        ("state.json", r#"{"version":1}"#),
        ("tasks/_index.json", "[]"),
    ];

    /// An invented 1.0 project and the record an import of it would hold.
    fn project() -> (tempfile::TempDir, (ImportComplete, Vec<LegacyFile>)) {
        let root = tempfile::tempdir().unwrap();
        let files = FILES
            .iter()
            .map(|(path, text)| {
                let file = root.path().join(".orchestry").join(path);
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                std::fs::write(file, text).unwrap();
                LegacyFile {
                    path: (*path).into(),
                    size: text.len() as u64,
                    sha256: Sha256::digest(text.as_bytes())
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect(),
                }
            })
            .collect();
        let complete = ImportComplete {
            version: 1,
            project_id: "synthetic-legacy-change".into(),
            project_dir_dev: 7,
            project_dir_ino: 9,
            completed_at: IMPORTED_AT,
            legacy_files: FILES.iter().map(|(path, _)| (*path).into()).collect(),
        };
        (root, (complete, files))
    }

    /// Each recorded file as it is on disk.
    fn on_disk(root: &Path) -> Vec<(Vec<u8>, SystemTime)> {
        FILES
            .iter()
            .map(|(path, _)| {
                let file = root.join(".orchestry").join(path);
                let modified = std::fs::metadata(&file).unwrap().modified().unwrap();
                (std::fs::read(file).unwrap(), modified)
            })
            .collect()
    }

    #[tokio::test]
    async fn a_database_with_no_import_starts() {
        let (root, _) = project();
        std::fs::write(root.path().join(".orchestry/state.json"), "changed").unwrap();

        check(root.path().to_path_buf(), None).await.unwrap();
    }

    #[tokio::test]
    async fn unchanged_and_removed_files_start() {
        let (root, record) = project();
        let state = root.path().join(".orchestry/state.json");
        let at = root.path().to_path_buf();

        check(at.clone(), Some(record.clone())).await.unwrap();
        std::fs::write(&state, FILES[1].1).unwrap();
        check(at.clone(), Some(record.clone())).await.unwrap();
        std::fs::remove_file(state).unwrap();
        std::fs::remove_dir_all(root.path().join(".orchestry/tasks")).unwrap();
        check(at, Some(record)).await.unwrap();
    }

    #[tokio::test]
    async fn changed_files_refuse_naming_each_and_the_import_time() {
        let (root, record) = project();
        // One of the same size, one grown.
        std::fs::write(
            root.path().join(".orchestry/state.json"),
            r#"{"version":2}"#,
        )
        .unwrap();
        std::fs::write(root.path().join(".orchestry/tasks/_index.json"), "[1]").unwrap();
        let before = on_disk(root.path());

        let refused = check(root.path().to_path_buf(), Some(record))
            .await
            .unwrap_err()
            .to_string();

        assert!(
            refused.contains("Changed: .orchestry/state.json, .orchestry/tasks/_index.json."),
            "{refused}"
        );
        assert!(refused.contains(IMPORTED_AT_TEXT), "{refused}");
        assert!(!refused.contains("agents/_index.json"), "{refused}");
        assert!(refused.contains("may already have migrated"), "{refused}");
        assert_eq!(on_disk(root.path()), before);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_compared_refuses() {
        let (root, record) = project();
        let state = root.path().join(".orchestry/state.json");
        std::fs::remove_file(&state).unwrap();
        std::fs::create_dir(state).unwrap();

        let refused = check(root.path().to_path_buf(), Some(record))
            .await
            .unwrap_err()
            .to_string();

        assert!(refused.contains("cannot compare"), "{refused}");
        assert!(refused.contains("state.json"), "{refused}");
        assert!(refused.contains(IMPORTED_AT_TEXT), "{refused}");
    }
}
