//! Locked native runtime paths (R33, R102). Slice 5 owns listener startup
//! and publication timing. Legacy startup and restore observations stay separate.
use super::{DISCOVERY_FILE, RUN_DIR, endpoint_in, io_error};
use crate::DaemonError;
use orch_infra::data_dir::DataDir;
use orch_infra::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) fn endpoint(
    data_dir: &Path,
    explicit: Option<&Path>,
    tmpdir: &Path,
) -> Result<PathBuf, DaemonError> {
    endpoint_in(&data_dir.join(RUN_DIR), data_dir, explicit, tmpdir)
}

/// The owner retains the stage name, while its blocking worker takes only
/// the open file and uses the shared discovery encoder.
pub(crate) struct RecordStage {
    run: Arc<ConfinedDir>,
    name: Option<String>,
    file: Arc<File>,
    /// Runs between the checks of a publication and its rename.
    #[cfg(test)]
    pub(crate) at_rename: Option<Box<dyn FnOnce() + Send>>,
}

impl RecordStage {
    pub(crate) fn create(data: &DataDir) -> Result<Self, DaemonError> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let run = data.root().open_dir(RUN_DIR).map_err(record_error)?;
        let stat =
            nix::sys::stat::fstat(&run).map_err(|error| record_error(io::Error::from(error)))?;
        if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
            return Err(DaemonError::InvalidArguments(
                "native run directory must be private".into(),
            ));
        }
        loop {
            let serial = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("{DISCOVERY_FILE}.{}.{serial}.tmp", std::process::id());
            match run.create_file(&name) {
                Ok(file) => {
                    return Ok(Self {
                        run: Arc::new(run),
                        name: Some(name),
                        file: Arc::new(file),
                        #[cfg(test)]
                        at_rename: None,
                    });
                }
                Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(record_error(error)),
            }
        }
    }

    pub(crate) fn writer(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }

    /// Publish after a successful write and sync. Keep the stage on failure so
    /// stop can report cleanup errors. On success the returned record owns removal.
    pub(crate) fn publish(&mut self) -> Result<PublishedRecord, DaemonError> {
        let name = self.name.as_deref().expect("unpublished discovery stage");
        self.check_identity(name)?;
        self.run
            .open_file_if_present(DISCOVERY_FILE, FileAccess::Untrusted)
            .map_err(record_error)?;
        #[cfg(test)]
        if let Some(hold) = self.at_rename.take() {
            hold();
        }
        self.run
            .rename(name, &self.run, DISCOVERY_FILE)
            .map_err(record_error)?;
        self.name = None;
        Ok(PublishedRecord {
            run: Arc::clone(&self.run),
            file: Arc::clone(&self.file),
        })
    }

    pub(crate) fn discard(mut self) -> Result<(), DaemonError> {
        self.unlink()
    }

    fn check_identity(&self, name: &str) -> Result<(), DaemonError> {
        let stage = self
            .run
            .open_file(name, FileAccess::Untrusted)
            .map_err(record_error)?;
        let named = stage.metadata().map_err(record_error)?;
        let held = self.file.metadata().map_err(record_error)?;
        if (named.dev(), named.ino()) != (held.dev(), held.ino()) {
            return Err(record_error(io::Error::other(
                "discovery stage was replaced",
            )));
        }
        Ok(())
    }

    fn unlink(&mut self) -> Result<(), DaemonError> {
        if let Some(name) = self.name.take() {
            // Like PublishedRecord::remove, this pair is serialized against
            // cooperating writers by the data directory lock.
            self.check_identity(&name)?;
            self.run.remove_file(name).map_err(|error| {
                io_error("discard native discovery stage", io::Error::other(error))
            })?;
        }
        Ok(())
    }
}

impl Drop for RecordStage {
    fn drop(&mut self) {
        if let Err(error) = self.unlink() {
            tracing::warn!(%error, "native discovery stage cleanup failed");
        }
    }
}

/// A record this daemon published. Its open file pins the inode, which tells it
/// apart from any other record.
///
/// The comparison and the unlink of [`Self::remove`] are two steps: they hold
/// only while every writer of `run/` takes the data directory lock first. A
/// same-user writer outside that rule can have its record unlinked.
pub(crate) struct PublishedRecord {
    run: Arc<ConfinedDir>,
    file: Arc<File>,
}

impl PublishedRecord {
    /// Removes `daemon.json` only while it is still this record. An absent or
    /// replaced record is left as it is.
    pub(crate) fn remove(self) -> Result<(), DaemonError> {
        let Some(named) = self
            .run
            .open_file_if_present(DISCOVERY_FILE, FileAccess::Untrusted)
            .map_err(record_error)?
        else {
            return Ok(());
        };
        let named = named.metadata().map_err(record_error)?;
        let held = self.file.metadata().map_err(record_error)?;
        if (named.dev(), named.ino()) != (held.dev(), held.ino()) {
            return Ok(());
        }
        self.run.remove_file(DISCOVERY_FILE).map_err(record_error)
    }
}

fn record_error(error: impl std::error::Error + Send + Sync + 'static) -> DaemonError {
    io_error("native run/daemon.json", io::Error::other(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_infra::data_dir::{Holder, LockKind};
    use orch_proto::discovery::DaemonRecord;
    use std::fs;

    #[test]
    fn publishes_only_into_the_locked_native_run_directory() {
        let scratch = tempfile::tempdir().expect("private fixture");
        let data = scratch.path().join("data");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "2026-01-01T00:00:00Z".into(),
            binary_version: "fixture".into(),
            executable: "/fixture/orch".into(),
        };
        let lock = DataDir::acquire(&data, &holder).expect("locked fixture data directory");
        let run = data.join(RUN_DIR);
        let visible = run.join(DISCOVERY_FILE);
        let mut temp = RecordStage::create(&lock).expect("fixture stage");
        let record = super::super::tests::record(scratch.path(), "fixture");
        super::super::write_stage(&temp.writer(), &record, File::sync_all)
            .expect("write fixture record");
        assert!(!visible.exists());
        temp.publish().expect("publish stage");
        let bytes = fs::read(&visible).expect("visible record");
        assert_eq!(DaemonRecord::decode(&bytes).expect("decode record"), record);
        assert_eq!(
            fs::metadata(&visible).expect("record mode").mode() & 0o777,
            0o600
        );

        let stopped = RecordStage::create(&lock).expect("create another stage");
        let worker = stopped.writer();
        stopped.discard().expect("drop unpublished stage");
        super::super::write_stage(&worker, &record, File::sync_all).expect("late writer");
        assert_eq!(fs::read_dir(&run).expect("list run").count(), 1);
        assert_eq!(fs::read(&visible).expect("keep old record"), bytes);
        assert!(!scratch.path().join(".orchestry").exists());
    }

    #[test]
    fn removal_takes_only_its_own_record() {
        let scratch = tempfile::tempdir().expect("private fixture");
        let data = scratch.path().join("data");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "2026-01-01T00:00:00Z".into(),
            binary_version: "fixture".into(),
            executable: "/fixture/orch".into(),
        };
        let lock = DataDir::acquire(&data, &holder).expect("locked fixture data directory");
        let visible = data.join(RUN_DIR).join(DISCOVERY_FILE);
        let record = super::super::tests::record(scratch.path(), "fixture");
        let publish = || {
            let mut stage = RecordStage::create(&lock).expect("fixture stage");
            super::super::write_stage(&stage.writer(), &record, File::sync_all)
                .expect("write fixture record");
            stage.publish().expect("publish stage")
        };

        publish().remove().expect("remove the published record");
        assert!(!visible.exists());

        let first = publish();
        let second = publish();
        first.remove().expect("a replaced record is not ours");
        assert!(visible.exists(), "the successor's record is kept");
        second.remove().expect("remove the successor's record");
        assert!(!visible.exists());

        let gone = publish();
        fs::remove_file(&visible).expect("remove behind its back");
        gone.remove().expect("an absent record is fine");
    }

    #[test]
    fn native_socket_uses_run_or_the_short_fallback() {
        let short = Path::new("/fixture/data");
        let tmp = Path::new("/fixture/tmp");
        assert_eq!(
            endpoint(short, None, tmp).expect("short default"),
            short.join("run/orch.sock")
        );
        let long = short.join("x".repeat(100));
        let fallback = endpoint(&long, None, tmp).expect("short fallback");
        assert!(fallback.starts_with(tmp));
        assert!(fallback.ends_with("orch.sock"));
        let explicit = tmp.join("override.sock");
        assert_eq!(
            endpoint(&long, Some(&explicit), tmp).expect("explicit socket"),
            explicit
        );
    }
}
