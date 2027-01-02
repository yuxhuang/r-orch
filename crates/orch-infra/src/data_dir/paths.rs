//! R33/R107: only a daemon-computed SHA-256 selects a project record.
use super::confined::{ConfinedDir, ConfinedError, FileAccess};
use super::{DataDirError, private_dir, same_inode};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::{Path, PathBuf};

fn invalid(message: impl Into<String>) -> DataDirError {
    DataDirError::InvalidLocation(message.into())
}

pub fn validate_project_id(id: &str) -> Result<(), DataDirError> {
    if id.is_empty()
        || id.len() > 63
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(invalid(
            "project id must be 1 to 63 ASCII letters, digits, '_' or '-'",
        ));
    }
    Ok(())
}

pub fn default_name(project: &Path) -> Result<String, DataDirError> {
    Ok(default_name_from_canonical(&project.canonicalize()?))
}

/// Derive the name from a path the caller has already resolved and verified.
pub fn default_name_from_canonical(canonical: &Path) -> String {
    use std::os::unix::ffi::OsStrExt;
    let base = canonical.file_name().unwrap_or_default().to_string_lossy();
    let slug: String = base
        .chars()
        .map(|c| {
            let lower = c.to_ascii_lowercase();
            if lower.is_ascii_alphanumeric() || "_-".contains(lower) {
                lower
            } else {
                '-'
            }
        })
        .take(32)
        .collect();
    let hash = format!("{:x}", Sha256::digest(canonical.as_os_str().as_bytes()));
    format!("{slug}-{}", &hash[..12])
}

fn record_name(id: &str) -> Result<String, DataDirError> {
    validate_project_id(id)?;
    Ok(format!("{:x}", Sha256::digest(id.as_bytes())))
}

/// Parse R107's record bytes without opening the named directory.
pub(crate) fn parse_record_path(bytes: &[u8]) -> Result<PathBuf, DataDirError> {
    if bytes.len() > 4096 {
        return Err(invalid("project record exceeds 4096 bytes"));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| invalid("project record is not UTF-8"))?;
    let line = text
        .strip_suffix('\n')
        .filter(|s| !s.contains(['\n', '\r', '\0']))
        .ok_or_else(|| invalid("project record must hold one absolute path and a newline"))?;
    let path = PathBuf::from(line);
    if !path.is_absolute() {
        return Err(invalid("project record must name an absolute path"));
    }
    Ok(path)
}

fn parse_record(bytes: &[u8]) -> Result<PathBuf, DataDirError> {
    let path = parse_record_path(bytes)?;
    private_dir(&ConfinedDir::open(&path)?)?;
    Ok(path)
}

pub fn read_project_record(data_home: &Path, id: &str) -> Result<PathBuf, DataDirError> {
    read_project_record_with(data_home, id, false)
}

/// Import refusals preserve the auxiliary record's metadata, including atime.
/// Use the ordinary confined reader and parser, but refuse if reads cannot be
/// made without updating access time. No ordinary-read fallback is permitted.
pub fn read_project_record_for_import(data_home: &Path, id: &str) -> Result<PathBuf, DataDirError> {
    read_project_record_with(data_home, id, true)
}

pub(crate) fn preserve_access_time(file: &std::fs::File) -> Result<(), DataDirError> {
    #[cfg(target_os = "linux")]
    {
        use nix::fcntl::{FcntlArg, OFlag, fcntl};
        let flags = fcntl(file, FcntlArg::F_GETFL).map_err(std::io::Error::from)?;
        fcntl(
            file,
            FcntlArg::F_SETFL(OFlag::from_bits_truncate(flags) | OFlag::O_NOATIME),
        )
        .map_err(std::io::Error::from)?;
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        Err(invalid("project record read cannot preserve access time"))
    }
}

fn read_project_record_with(
    data_home: &Path,
    id: &str,
    preserve_atime: bool,
) -> Result<PathBuf, DataDirError> {
    let name = record_name(id)?;
    let read = || -> Result<PathBuf, DataDirError> {
        let home = ConfinedDir::open(data_home)?;
        private_dir(&home)?;
        let projects = home.open_dir("projects")?;
        private_dir(&projects)?;
        let mut bytes = Vec::new();
        let file = projects.open_file(&name, FileAccess::Untrusted)?;
        if preserve_atime {
            // Opening and fstat do not read bytes. Set the flag on this same
            // checked descriptor before the first read, retaining confinement.
            preserve_access_time(&file)?;
        }
        file.take(4097).read_to_end(&mut bytes)?;
        parse_record(&bytes)
    };
    read().map_err(|e| invalid(format!("project record projects/{name}: {e}")))
}

/// A record as one open file held it: that file, and the directory it names.
struct Record {
    file: std::fs::File,
    path: PathBuf,
}

fn record_in(projects: &ConfinedDir, name: &str) -> Result<Option<Record>, DataDirError> {
    let read = || -> Result<Option<Record>, DataDirError> {
        let Some(file) = projects.open_file_if_present(name, FileAccess::Untrusted)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        (&file).take(4097).read_to_end(&mut bytes)?;
        Ok(Some(Record {
            file,
            path: parse_record_path(&bytes)?,
        }))
    };
    read().map_err(|e| invalid(format!("project record projects/{name}: {e}")))
}

/// `name` below `home`, private, or `None` when there is definitely none.
fn present_private_dir(
    home: &ConfinedDir,
    name: &str,
) -> Result<Option<ConfinedDir>, DataDirError> {
    let dir = match home.open_dir(name) {
        Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        dir => dir?,
    };
    private_dir(&dir)?;
    Ok(Some(dir))
}

/// R107's record directory for one project, as `init` first found it. What
/// existed then is held from that first read through publication, and the
/// record stays what was read until this publishes it.
pub(crate) struct RecordParent {
    /// The data home.
    path: PathBuf,
    name: String,
    /// The deepest directory of `path` and its ancestors that existed.
    anchor_path: PathBuf,
    anchor: ConfinedDir,
    projects: Option<ConfinedDir>,
    record: Option<Record>,
}

impl RecordParent {
    /// Only reads. Neither the data home nor the record has to exist; what is
    /// there must be private, and what cannot be read is not absent.
    pub(crate) fn admit(data_home: &Path, id: &str) -> Result<Self, DataDirError> {
        let name = record_name(id)?;
        let mut anchor_path = data_home;
        let anchor = loop {
            match ConfinedDir::open(anchor_path) {
                Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    anchor_path = anchor_path
                        .parent()
                        .ok_or_else(|| invalid("no part of the data home exists"))?;
                }
                opened => break opened?,
            }
        };
        let mut projects = None;
        let mut record = None;
        if anchor_path == data_home {
            private_dir(&anchor)?;
            projects = present_private_dir(&anchor, "projects")?;
            if let Some(projects) = &projects {
                record = record_in(projects, &name)?;
            }
        }
        Ok(Self {
            path: data_home.to_owned(),
            name,
            anchor_path: anchor_path.to_owned(),
            anchor,
            projects,
            record,
        })
    }

    /// The directory the record names.
    pub(crate) fn recorded(&self) -> Option<&Path> {
        self.record.as_ref().map(|record| record.path.as_path())
    }

    /// The data home, when it is held.
    pub(crate) fn home(&self) -> Option<&ConfinedDir> {
        (self.anchor_path == self.path).then_some(&self.anchor)
    }

    /// The deepest held directory on the way to the data home.
    pub(crate) fn anchor(&self) -> &ConfinedDir {
        &self.anchor
    }

    pub(crate) fn projects(&self) -> Option<&ConfinedDir> {
        self.projects.as_ref()
    }

    /// The names still lead to the directories held, and the record is the one
    /// read: not gone, not replaced and, where there was none, still absent.
    pub(crate) fn check(&mut self) -> Result<(), DataDirError> {
        same_inode(&self.anchor, &ConfinedDir::open(&self.anchor_path)?)?;
        // Another project may have created part of the shared home since
        // admission. Verify it now and pin the descriptors used from here on.
        let missing = self
            .path
            .strip_prefix(&self.anchor_path)
            .map_err(|_| invalid("the data home moved"))?
            .to_owned();
        for part in missing.components() {
            match self.anchor.open_dir(part) {
                Ok(dir) => {
                    self.anchor = dir;
                    self.anchor_path.push(part);
                }
                Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(home) = self.home() {
            private_dir(home)?;
            if let Some(projects) = &self.projects {
                home.check_child_dir("projects", projects)?;
                private_dir(projects)?;
            } else {
                self.projects = present_private_dir(home, "projects")?;
            }
        }
        let now = match &self.projects {
            Some(projects) => record_in(projects, &self.name)?,
            None => None,
        };
        match (&self.record, now) {
            (None, None) => Ok(()),
            (Some(before), Some(now))
                if before.path == now.path && same_inode(&before.file, &now.file).is_ok() =>
            {
                Ok(())
            }
            _ => Err(invalid("the project record is not the one that was read")),
        }
    }

    /// Make what was missing of `home/projects/`, below what is held.
    pub(crate) fn create(&mut self) -> Result<(), DataDirError> {
        let missing = self
            .path
            .strip_prefix(&self.anchor_path)
            .map_err(|_| invalid("the data home moved"))?
            .to_owned();
        for part in missing.components() {
            self.anchor = self.anchor.ensure_dir(part)?;
            self.anchor_path.push(part);
        }
        private_dir(&self.anchor)?;
        if self.projects.is_none() {
            let projects = self.anchor.ensure_dir("projects")?;
            private_dir(&projects)?;
            self.projects = Some(projects);
        }
        self.check()
    }

    /// As `write_project_record`, through the held directory and without the
    /// barriers above it, which the caller owes. From here [`Self::check`]
    /// requires the file this call left.
    pub(crate) fn publish(&mut self, data_dir: &Path) -> Result<(), DataDirError> {
        let projects = self
            .projects
            .as_ref()
            .ok_or_else(|| invalid("the record directory is not held"))?;
        let text = record_text(data_dir)?;
        let file = projects.publish_new_file(
            self.name.as_ref(),
            text.as_bytes(),
            nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
        )?;
        self.record = Some(Record {
            file,
            path: data_dir.to_owned(),
        });
        Ok(())
    }
}

/// The bytes of the record, for a directory it may name.
fn record_text(data_dir: &Path) -> Result<String, DataDirError> {
    let text = format!(
        "{}\n",
        data_dir
            .to_str()
            .ok_or_else(|| invalid("data directory is not UTF-8"))?
    );
    parse_record(text.as_bytes())?;
    Ok(text)
}

/// Publish once. A record already at the hash is accepted only for the same
/// directory; it is never truncated, chmodded or followed through a link.
pub fn write_project_record(
    data_home: &Path,
    id: &str,
    data_dir: &Path,
) -> Result<(), DataDirError> {
    let name = record_name(id)?;
    let text = record_text(data_dir)?;
    let home = match ConfinedDir::create(data_home) {
        Ok(root) => root,
        Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            ConfinedDir::open(data_home)?
        }
        Err(e) => return Err(e.into()),
    };
    private_dir(&home)?;
    let projects = home.ensure_dir("projects")?;
    private_dir(&projects)?;
    publish_record(&projects, &name, &text, data_dir)?;
    home.sync()?;
    // Retry the parent barrier too, including when a previous call linked the
    // record but failed before the newly created home became durable.
    ConfinedDir::open(
        data_home
            .parent()
            .ok_or_else(|| invalid("data home has no parent"))?,
    )?
    .sync()?;
    Ok(())
}

fn publish_record(
    projects: &ConfinedDir,
    name: &str,
    text: &str,
    data_dir: &Path,
) -> Result<(), DataDirError> {
    let mut invalid_record = None;
    let publication = projects.publish_file(
        std::ffi::OsStr::new(name),
        text.as_bytes(),
        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
        |bytes| {
            let existing = parse_record(bytes).map_err(|error| {
                let detail = error.to_string();
                invalid_record = Some(error);
                std::io::Error::new(std::io::ErrorKind::InvalidData, detail)
            })?;
            if existing != data_dir {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    "project record already names another directory",
                )
                .into());
            }
            Ok(())
        },
    );
    // Keep the public parse error when confined publication rejects a record.
    if let Some(error) = invalid_record {
        return Err(error);
    }
    Ok(publication?)
}

/// The caller supplies environment choices. This module never reads a home or
/// creates state merely to resolve where an existing project lives.
pub fn resolve(
    data_dir: Option<&Path>,
    data_home: &Path,
    id: &str,
) -> Result<PathBuf, DataDirError> {
    if let Some(path) = data_dir {
        if !path.is_absolute() {
            return Err(invalid("ORCH_DATA_DIR must be absolute"));
        }
        return Ok(path.to_owned());
    }
    read_project_record(data_home, id)
}

#[cfg(all(test, target_os = "linux"))]
mod publication_tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    #[test]
    fn record_creates_private_parents_and_preserves_matching_inode() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        let home = root.path().join("home");
        write_project_record(&home, "project", &data).unwrap();
        let record = home.join("projects").join(record_name("project").unwrap());
        let before = std::fs::metadata(&record).unwrap();
        for path in [&home, &home.join("projects")] {
            assert_eq!(std::fs::metadata(path).unwrap().mode() & 0o777, 0o700);
        }
        assert_eq!(before.mode() & 0o777, 0o600);
        write_project_record(&home, "project", &data).unwrap();
        assert_eq!(std::fs::metadata(record).unwrap().ino(), before.ino());
        assert_eq!(read_project_record(&home, "project").unwrap(), data);
    }

    #[test]
    fn record_rejects_untrusted_data_locations_before_creating_home() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let home = root.path().join("home");
        std::fs::create_dir(&data).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(write_project_record(&home, "project", &data).is_err());
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = root.path().join("link");
        symlink(&data, &link).unwrap();
        assert!(write_project_record(&home, "project", &link).is_err());
        assert!(write_project_record(&home, "../project", &data).is_err());
        assert!(write_project_record(&home, "project", Path::new("relative")).is_err());
        assert!(!home.exists());
    }
}

#[cfg(test)]
mod project_name_tests {
    use super::*;
    use std::os::unix::ffi::OsStrExt;

    #[test]
    fn dotted_basename_uses_r107_alphabet_without_changing_path_hash() {
        let root = tempfile::tempdir().unwrap();
        for (name, slug) in [
            ("My.Project", "my-project"),
            ("Valid_Source-09", "valid_source-09"),
        ] {
            let path = root.path().join(name);
            std::fs::create_dir(&path).unwrap();
            let canonical = path.canonicalize().unwrap();
            let hash = format!("{:x}", Sha256::digest(canonical.as_os_str().as_bytes()));
            let id = default_name(&path).unwrap();
            assert_eq!(id, format!("{slug}-{}", &hash[..12]));
            validate_project_id(&id).unwrap();
        }
    }
}
