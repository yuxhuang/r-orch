//! F27 S8 cases on the offline entry and the consent decision, on invented
//! projects in temporary directories. No daemon runs and nothing is dispatched.
use super::*;
use crate::restore::{OfflinePlace, RestoreOutcome, RestoreRequest, restore_offline};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
};

const MARKER: &str = "restore-in-progress";

/// A format 2 marker written by hand, not by the product's writer.
fn marker(format: u32, direction: &str) -> Vec<u8> {
    let staging = "0123456789abcdef".repeat(2);
    let hash = "ab".repeat(32);
    let lineage = "cd".repeat(16);
    format!(
        "{{\"format\":{format},\"staging\":\"{staging}\",\
         \"replaced_at\":\"20260101T000000.000000000Z\",\"backup\":\"synthetic-archive\",\
         \"manifest_sha256\":\"{hash}\",\"lineage\":\"{lineage}\",\
         \"generation\":\"synthetic-generation1\",\"confirmation\":\"typed\",\
         \"direction\":\"{direction}\",\"database_sha256\":\"{hash}\",\
         \"replaced\":[false,false,false,true,true,true,false],\
         \"staged\":[true,false,false,true,true,true,true],\
         \"project_id\":\"p\",\"archive_sha256\":\"{hash}\"}}"
    )
    .into_bytes()
}

fn private_directory(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("a synthetic directory");
}

/// An invented project whose data directory holds only a standing marker. It has
/// 1.0's lock file, as a project that 1.0 served does: a recovery takes that lock
/// and so has no listener to look for before it reads the marker.
struct Stopped {
    _temp: tempfile::TempDir,
    base: PathBuf,
}

impl Stopped {
    fn with(bytes: &[u8]) -> Self {
        let temp = tempfile::tempdir().expect("an invented project");
        let base = temp.path().canonicalize().expect("its canonical path");
        for name in ["project", "project/.orchestry", "home"] {
            private_directory(&base.join(name));
        }
        fs::write(base.join("project/.orch-project"), b"p\n").expect("the pointer");
        let legacy = base.join("project/.orchestry/.daemon-owner.lock");
        fs::write(&legacy, b"").expect("1.0's lock file");
        fs::set_permissions(&legacy, fs::Permissions::from_mode(0o600)).expect("a private lock");
        let holder = Holder {
            kind: LockKind::Restore,
            pid: std::process::id(),
            started_at: "2026-01-02T00:00:00Z".into(),
            binary_version: "test".into(),
            executable: "synthetic".into(),
        };
        drop(DataDir::acquire(&base.join("data"), &holder).expect("an invented data directory"));
        let path = base.join("data").join(MARKER);
        fs::write(&path, bytes).expect("the standing marker");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("a private marker");
        Self { _temp: temp, base }
    }

    /// Every entry and file below the fixture, but for the lock's holder record.
    fn tree(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut found = BTreeMap::new();
        let mut pending = vec![self.base.clone()];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(directory).expect("list the fixture") {
                let entry = entry.expect("a directory entry");
                let path = entry.path();
                let bytes = if entry.file_type().expect("a file type").is_dir() {
                    pending.push(path.clone());
                    Vec::new()
                } else if path == self.base.join("data/orch.lock") {
                    Vec::new()
                } else {
                    fs::read(&path).expect("read a file")
                };
                found.insert(path, bytes);
            }
        }
        found
    }

    async fn run(&self, request: RestoreRequest) -> RestoreOutcome {
        let place = OfflinePlace {
            project: self.base.join("project"),
            data_home: self.base.join("home"),
            data_dir: Some(self.base.join("data")),
            tmp_dir: self.base.join("tmp"),
            socket: None,
        };
        restore_offline(place, request, &mut |_| {
            panic!("a recovery form discloses and asks nothing")
        })
        .await
    }
}

/// Both plain recovery forms on a standing marker that is not a plain one.
async fn refused_and_untouched(bytes: &[u8], reason: &str) {
    for abandon in [false, true] {
        let stopped = Stopped::with(bytes);
        let before = stopped.tree();
        let request = if abandon {
            RestoreRequest::Abandon
        } else {
            RestoreRequest::Continue
        };

        let outcome = stopped.run(request).await;

        assert_eq!(
            outcome.exit_code, 1,
            "abandon {abandon}: {}",
            outcome.detail
        );
        assert!(
            outcome.detail.contains(reason),
            "abandon {abandon}: {}",
            outcome.detail
        );
        assert_eq!(stopped.tree(), before, "abandon {abandon}");
    }
}

#[tokio::test]
async fn plain_recovery_refuses_every_phase_of_an_unfinished_archive_import_and_changes_nothing() {
    for direction in ["forward", "discovery", "back"] {
        refused_and_untouched(
            &marker(2, direction),
            "its format number is an archive import's",
        )
        .await;
    }
}

#[tokio::test]
async fn plain_recovery_refuses_a_newer_marker_format_and_changes_nothing() {
    refused_and_untouched(&marker(3, "forward"), "a newer orch wrote it, in format 3").await;
}

#[test]
fn a_question_that_cannot_be_answered_is_not_taken_as_consent() {
    let temp = tempfile::tempdir().expect("an invented destination");
    let held = DataDir::acquire(
        &temp.path().join("data"),
        &Holder {
            kind: LockKind::Restore,
            pid: std::process::id(),
            started_at: "2026-01-02T00:00:00Z".into(),
            binary_version: "test".into(),
            executable: "synthetic".into(),
        },
    )
    .expect("hold the invented destination");

    let refusal = confirm_destination(
        &held,
        false,
        &mut |row| match row {
            RestorePreview::Question => Err(io::Error::other("no answer")),
            _ => Ok(true),
        },
        |_, _| Ok("invented destination"),
        |_| panic!("no recheck without an answer"),
    );

    assert!(matches!(
        refusal,
        Err(ConsentRefusal::Check(error)) if error.to_string() == "no answer"
    ));
}
