//! Ephemeral session files below the locked daemon directory.
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use nix::unistd::{UnlinkatFlags, unlinkat};

use super::{ConfinedDir, ConfinedError, DataDir, DataDirError, private_dir};

const DIRS: [(&str, &str); 2] = [("transfers", "part"), ("staged", "png")];

/// The runtime owns the seal. A session clone cannot retain the data lock.
#[derive(Clone)]
pub struct Staging {
    data: Weak<DataDir>,
    sealed: Arc<Mutex<bool>>,
}

impl Staging {
    /// Recover only the daemon's two scratch namespaces, under its lock.
    pub fn recover(data: &Arc<DataDir>) -> Result<Self, DataDirError> {
        Self::sweep(data)?;
        Ok(Self {
            data: Arc::downgrade(data),
            sealed: Default::default(),
        })
    }

    fn sweep(data: &DataDir) -> Result<(), DataDirError> {
        let run = data.root().open_dir_no_mount("run")?;
        private_dir(&run)?;
        for (name, extension) in DIRS {
            let dir = match run.open_dir_no_mount(name) {
                Ok(dir) => dir,
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            private_dir(&dir)?;
            for entry in dir.list()? {
                if Path::new(&entry).extension() == Some(OsStr::new(extension)) {
                    // The name comes from this held directory. Unlink a stale
                    // entry without opening it or following its final link.
                    unlinkat(&dir, entry.as_os_str(), UnlinkatFlags::NoRemoveDir)
                        .map_err(io::Error::from)?;
                }
            }
        }
        Ok(())
    }

    /// Seal before sweeping so a held session can never recreate scratch.
    pub fn stop(&self) -> Result<(), DataDirError> {
        let mut sealed = self.sealed.lock().expect("staging seal");
        *sealed = true;
        let data = self.data()?;
        Self::sweep(&data)
    }

    fn data(&self) -> Result<Arc<DataDir>, DataDirError> {
        self.data.upgrade().ok_or_else(stopped)
    }

    fn access<T>(
        &self,
        run: impl FnOnce(&DataDir) -> Result<T, DataDirError>,
    ) -> Result<T, DataDirError> {
        let sealed = self.sealed.lock().expect("staging seal");
        if *sealed {
            return Err(stopped());
        }
        let data = self.data()?;
        run(&data)
    }

    /// The directories of staged images and of transfers, spelled as their
    /// tickets are.
    pub fn namespaces(&self) -> Result<(PathBuf, PathBuf), DataDirError> {
        self.access(|data| {
            let run = data.path.join("run");
            let [(transfers, _), (staged, _)] = DIRS;
            Ok((run.join(staged), run.join(transfers)))
        })
    }

    /// Prove that `held` is outside the data directory this runtime holds,
    /// whatever spelling or mount led to it.
    #[cfg(target_os = "linux")]
    pub fn prove_outside(&self, held: &File) -> Result<(), DataDirError> {
        self.access(|data| Ok(super::provenance::outside(held, data.root())?))
    }

    pub fn transfer(&self, name: &str) -> Result<ScratchFile, DataDirError> {
        self.create(DIRS[0], name)
    }

    pub fn image(&self, name: &str) -> Result<ScratchFile, DataDirError> {
        self.create(DIRS[1], name)
    }

    fn create(&self, (folder, ext): (&str, &str), stem: &str) -> Result<ScratchFile, DataDirError> {
        self.access(|data| {
            let run = data.root().open_dir_no_mount("run")?;
            private_dir(&run)?;
            run.ensure_dir(folder)?;
            let directory = run.open_dir_no_mount(folder)?;
            private_dir(&directory)?;
            let name = format!("{stem}.{ext}");
            let file = directory.create_file(&name)?;
            Ok(ScratchFile {
                owner: self.clone(),
                path: data.path.join("run").join(folder).join(&name),
                directory,
                name,
                file,
            })
        })
    }
}

fn stopped() -> DataDirError {
    io::Error::other("staging is stopped").into()
}

/// The path is sent as an opaque wire ticket. All I/O uses the held inode.
pub struct ScratchFile {
    owner: Staging,
    directory: ConfinedDir,
    name: String,
    path: PathBuf,
    file: File,
}

impl ScratchFile {
    pub fn ticket(&self) -> &Path {
        &self.path
    }

    pub fn read(&self, limit: usize) -> Result<Vec<u8>, DataDirError> {
        self.owner.access(|_| {
            self.directory
                .check_held_entry(self.name.as_ref(), &self.file)?;
            let mut file = &self.file;
            file.rewind()?;
            let mut bytes = Vec::new();
            file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
            Ok(bytes)
        })
    }

    pub fn append(&self, offset: usize, bytes: &[u8]) -> Result<(), DataDirError> {
        self.owner.access(|_| {
            self.directory
                .check_held_entry(self.name.as_ref(), &self.file)?;
            if self.file.metadata()?.len() != offset as u64 {
                return Err(io::Error::other("staged transfer length changed").into());
            }
            let mut file = &self.file;
            file.seek(io::SeekFrom::Start(offset as u64))?;
            file.write_all(bytes)?;
            Ok(())
        })
    }
}

impl Drop for ScratchFile {
    fn drop(&mut self) {
        let _ = self.owner.access(|_| {
            self.directory
                .check_held_entry(self.name.as_ref(), &self.file)?;
            self.directory.remove_file(&self.name)?;
            Ok(())
        });
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn fixture() -> (tempfile::TempDir, DataDir) {
        let temp = tempfile::tempdir().expect("new invented data directory");
        let data = DataDir::acquire(&temp.path().join("data"), &holder())
            .expect("hold invented data directory");
        (temp, data)
    }

    fn holder() -> super::super::Holder {
        super::super::Holder {
            kind: super::super::LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    #[test]
    fn transfers_and_images_use_private_files_and_stop_clears_only_scratch() {
        let (_root, data) = fixture();
        let data = Arc::new(data);
        let staging = Staging::recover(&data).expect("new scratch generation");
        let transfer = staging.transfer("example").expect("exclusive upload");
        let image = staging.image("example").expect("exclusive image");
        transfer.append(0, b"some bytes").expect("append bytes");
        assert!(transfer.append(0, b"replacement").is_err());
        assert_eq!(
            transfer.read(10).expect("read uploaded bytes"),
            b"some bytes"
        );
        assert!(staging.transfer("example").is_err());
        for file in [&transfer, &image] {
            let mode = file
                .ticket()
                .metadata()
                .expect("scratch metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
            let directory = file.ticket().parent().expect("scratch parent");
            assert_eq!(
                directory
                    .metadata()
                    .expect("directory metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        let keep = image.ticket().with_extension("keep");
        std::fs::write(&keep, b"distinct").expect("put unrelated file beside image");
        staging.stop().expect("stop sweeps while the lock is held");
        assert!(!transfer.ticket().exists());
        assert!(!image.ticket().exists());
        assert_eq!(
            std::fs::read(&keep).expect("unrelated file survives"),
            b"distinct"
        );
        assert!(staging.transfer("after-stop").is_err());
        assert!(transfer.append(10, b"late").is_err());
    }

    #[test]
    fn startup_sweep_is_confined_and_session_handle_keeps_no_data_lock() {
        let (root, data) = fixture();
        let data = Arc::new(data);
        let staging = Staging::recover(&data).expect("new scratch generation");
        let transfer = staging.transfer("interrupted").expect("open upload");
        let image = staging.image("interrupted").expect("open image");
        let (_other_root, other) = fixture();
        let outside = other.database_path().with_file_name("canary");
        std::fs::write(&outside, b"outside").expect("seed independent canary");
        let link = image.ticket().with_file_name("stale.png");
        symlink(&outside, &link).expect("seed final link");
        drop(data);
        assert!(staging.image("after-release").is_err());
        let reopened = Arc::new(
            DataDir::acquire_existing(&root.path().join("data"), &holder())
                .expect("reacquire while old session handles still exist"),
        );
        assert!(transfer.ticket().exists());
        assert!(image.ticket().exists());
        Staging::recover(&reopened).expect("sweep stale entries on restart");
        assert!(!image.ticket().exists());
        assert!(!transfer.ticket().exists());
        assert_eq!(
            std::fs::symlink_metadata(link)
                .expect_err("stale link itself is gone")
                .kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            std::fs::read(&outside).expect("canary is untouched"),
            b"outside"
        );
    }

    #[tokio::test]
    async fn backup_and_export_exclude_both_scratch_folders() {
        use crate::sqlite::{
            ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous,
            open_connection,
        };
        use orch_core::store::{Caller, Principal};

        const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
        let (temp, data) = fixture();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open invented SQLite project");
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("fixture connection");
        connection
            .execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .expect("seed the invented project catalogue");
        drop(connection);
        let staging = Staging::recover(&data).expect("open empty scratch");
        let transfer = staging.transfer("canary").expect("create scratch transfer");
        let image = staging.image("canary").expect("create scratch image");
        transfer
            .append(0, b"transfer canary")
            .expect("write transfer canary");
        image
            .append(0, b"image canary")
            .expect("write image canary");

        let owner = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let exclusion = DeletionExclusion::default();
        let backup = storage
            .backup(owner.clone(), &exclusion, GENERATION)
            .expect("back up the invented project");
        let backup = data
            .root()
            .open_dir("backups")
            .expect("open backups")
            .open_dir(backup)
            .expect("open new backup");
        assert_eq!(
            backup.list().expect("read backup inventory"),
            ["blobs", "manifest.json", "orch.db", "repos"]
        );

        let output = temp.path().join("output");
        let workspaces = temp.path().join("workspaces");
        std::fs::create_dir(&output).expect("create invented export destination");
        std::fs::create_dir(&workspaces).expect("create invented workspace directory");
        let workspaces = ConfinedDir::open(&workspaces).expect("open invented workspace directory");
        let archive = output.join("export.tar");
        storage
            .export_to(owner, &exclusion, GENERATION, &workspaces, &archive, |_| {
                Ok(())
            })
            .expect("export the invented project");
        let mut archive = tar::Archive::new(File::open(archive).expect("open exported archive"));
        let mut paths = Vec::new();
        for entry in archive.entries().expect("list exported archive") {
            let entry = entry.expect("read exported member");
            let path = entry.path().expect("decode exported member").into_owned();
            assert!(
                !path.starts_with("run"),
                "unexpected scratch member: {path:?}"
            );
            assert!(!matches!(
                path.extension().and_then(OsStr::to_str),
                Some("part" | "png")
            ));
            paths.push(path);
        }
        assert!(paths.iter().any(|path| path == Path::new("orch.db")));
        assert_eq!(
            transfer.read(32).expect("transfer remains staged"),
            b"transfer canary"
        );
        assert_eq!(
            image.read(32).expect("image remains staged"),
            b"image canary"
        );
        storage
            .close()
            .await
            .expect("close invented SQLite project");
    }

    #[test]
    fn startup_refuses_a_link_in_place_of_either_scratch_directory() {
        for (name, extension) in DIRS {
            let (_root, data) = fixture();
            let data = Arc::new(data);
            let outside = tempfile::tempdir().expect("invented external directory");
            let canary = outside.path().join(format!("canary.{extension}"));
            std::fs::write(&canary, b"outside").expect("write outside scratch directory");
            let run = data.database_path().with_file_name("run");
            symlink(outside.path(), run.join(name)).expect("plant scratch directory link");
            assert!(Staging::recover(&data).is_err(), "{name}");
            assert_eq!(
                std::fs::read(canary).expect("outside file survives"),
                b"outside"
            );
        }
    }
}
