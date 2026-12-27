//! Read-only admission for the inactive SQLite init sequence.
use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, openat};
use nix::sys::stat::{FileStat, Mode, SFlag, fstat, fstatat};
use orch_infra::data_dir::DataDirError;
use orch_infra::data_dir::confined::{ConfinedDir, FileAccess};
use orch_infra::data_dir::paths::{default_name_from_canonical, validate_project_id};
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::io::{self, Read};
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

// Keep these names and the traversal limit aligned with R34 discovery.
const LEGACY_STATE: [(&str, SFlag); 10] = [
    ("config.yml", SFlag::S_IFREG),
    ("state.json", SFlag::S_IFREG),
    ("tasks", SFlag::S_IFDIR),
    ("agents", SFlag::S_IFDIR),
    ("goals", SFlag::S_IFDIR),
    ("teams", SFlag::S_IFDIR),
    ("messages", SFlag::S_IFDIR),
    ("context", SFlag::S_IFDIR),
    ("runs", SFlag::S_IFDIR),
    ("attachments", SFlag::S_IFDIR),
];
const MAX_DIRECTORY_ENTRIES: usize = 1024;

fn invalid(path: &Path, reason: &str) -> DataDirError {
    DataDirError::InvalidLocation(format!("refusing {path:?}: {reason}"))
}

fn stat(file: &impl AsFd) -> Result<FileStat, DataDirError> {
    Ok(fstat(file).map_err(io::Error::from)?)
}

fn same_inode(a: &FileStat, b: &FileStat) -> bool {
    (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)
}

fn check_identity(
    path: &Path,
    expected: &FileStat,
    opened: &ConfinedDir,
) -> Result<(), DataDirError> {
    if !same_inode(expected, &stat(opened)?) {
        return Err(invalid(path, "directory changed during admission"));
    }
    Ok(())
}

fn check_private(file: &impl AsFd) -> Result<(), DataDirError> {
    let stat = stat(file)?;
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
        return Err(DataDirError::Permissions);
    }
    Ok(())
}

/// Resolve the existing prefix without following a link. Check path syntax
/// before stopping at an absent tail.
fn open_external_dir(
    traversal_root: &Path,
    path: &Path,
    project: &Path,
    project_stat: &FileStat,
) -> Result<Option<ConfinedDir>, DataDirError> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err(invalid(
            path,
            "expected an absolute path without parent components",
        ));
    }
    if path.starts_with(project) || project.starts_with(path) {
        return Err(invalid(
            path,
            "data location must be disjoint from the project",
        ));
    }
    let relative = path
        .strip_prefix(traversal_root)
        .map_err(|_| invalid(path, "data location is outside the traversal root"))?;
    let mut parent = ConfinedDir::open(traversal_root)?;
    if same_inode(&stat(&parent)?, project_stat) {
        return Err(invalid(
            path,
            "data location must be disjoint from the project",
        ));
    }
    for name in relative.components().filter_map(|part| match part {
        Component::Normal(name) => Some(name),
        _ => None,
    }) {
        let Some(child) = open_dir_if_present(&parent, name)? else {
            return Ok(None);
        };
        if same_inode(&stat(&child)?, project_stat) {
            return Err(invalid(
                path,
                "data location must be disjoint from the project",
            ));
        }
        parent = child;
    }
    Ok(Some(parent))
}

fn open_dir_if_present(
    parent: &ConfinedDir,
    name: &OsStr,
) -> Result<Option<ConfinedDir>, DataDirError> {
    let before = match fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(before) => before,
        Err(Errno::ENOENT) => return Ok(None),
        Err(error) => return Err(io::Error::from(error).into()),
    };
    let child = parent.open_dir(name)?;
    let path = Path::new(name);
    check_identity(path, &before, &child)?;
    let mut exact_name = false;
    scan_directory(parent, path, |listed| {
        exact_name |= listed == name;
        Ok(())
    })?;
    if !exact_name {
        return Err(invalid(path, "exact directory name was not listed"));
    }
    let after = fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    if !same_inode(&before, &after) {
        return Err(invalid(path, "directory changed during admission"));
    }
    Ok(Some(child))
}

fn scan_directory(
    dir: &ConfinedDir,
    path: &Path,
    mut visit: impl FnMut(&OsStr) -> Result<(), DataDirError>,
) -> Result<(), DataDirError> {
    // Open a fresh description relative to the held directory so every scan
    // starts at the beginning and does not change the held descriptor's offset.
    let fd = openat(
        dir,
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let mut listing = Dir::from_fd(fd).map_err(io::Error::from)?;
    let entries = listing.iter().filter(
        |entry| !matches!(entry, Ok(entry) if matches!(entry.file_name().to_bytes(), b"." | b"..")),
    );
    for (index, entry) in entries.enumerate() {
        let entry = entry.map_err(io::Error::from)?;
        if index == MAX_DIRECTORY_ENTRIES {
            return Err(invalid(path, "too many entries in directory scan"));
        }
        visit(OsStr::from_bytes(entry.file_name().to_bytes()))?;
    }
    Ok(())
}

fn check_legacy_entry(
    dir: &ConfinedDir,
    name: &OsStr,
    kind: SFlag,
    listed: bool,
) -> Result<bool, DataDirError> {
    match fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) if SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT == kind => Ok(true),
        Ok(_) => Err(invalid(
            Path::new(name),
            "legacy entry has an unexpected type",
        )),
        Err(Errno::ENOENT) if !listed => Ok(false),
        Err(error) => Err(io::Error::from(error).into()),
    }
}

fn has_template(dir: &ConfinedDir) -> Result<bool, DataDirError> {
    let mut found = false;
    scan_directory(dir, Path::new("templates"), |name| {
        if name.as_bytes().ends_with(b".md") {
            found |= check_legacy_entry(dir, name, SFlag::S_IFREG, true)?;
        }
        Ok(())
    })?;
    Ok(found)
}

fn has_legacy_state(state: &ConfinedDir) -> Result<bool, DataDirError> {
    for (name, kind) in LEGACY_STATE {
        if check_legacy_entry(state, name.as_ref(), kind, false)? {
            return Ok(true);
        }
    }
    match open_dir_if_present(state, "templates".as_ref())? {
        Some(templates) => has_template(&templates),
        None => Ok(false),
    }
}

fn read_record(home: &ConfinedDir, id: &str) -> Result<Option<PathBuf>, DataDirError> {
    check_private(home)?;
    let Some(records) = open_dir_if_present(home, "projects".as_ref())? else {
        return Ok(None);
    };
    check_private(&records)?;
    let name = format!("{:x}", Sha256::digest(id.as_bytes()));
    let Some(file) = records.open_file_if_present(&name, FileAccess::Untrusted)? else {
        return Ok(None);
    };
    check_private(&file)?;
    let mut text = String::new();
    file.take(4097).read_to_string(&mut text)?;
    let path = text
        .strip_suffix('\n')
        .filter(|path| {
            text.len() <= 4096
                && Path::new(path).is_absolute()
                && !path.contains(['\n', '\r', '\0'])
        })
        .ok_or_else(|| invalid(Path::new(&name), "invalid project record"))?;
    Ok(Some(PathBuf::from(path)))
}

fn prepare(
    project: &Path,
    data_home: &Path,
    override_dir: Option<&Path>,
    #[cfg(test)] traversal_root: &Path,
) -> Result<(), DataDirError> {
    #[cfg(not(test))]
    let traversal_root = Path::new("/");

    for path in [project, data_home].into_iter().chain(override_dir) {
        if path.as_os_str().as_bytes().contains(&0) {
            return Err(invalid(path, "path contains a NUL byte"));
        }
    }
    let root = ConfinedDir::open(project)?;
    let project = project.canonicalize()?;
    let project_stat = stat(&root)?;
    check_identity(&project, &project_stat, &ConfinedDir::open(&project)?)?;
    let id = default_name_from_canonical(&project);
    let pointer_name = ".orch-project";
    match root.open_file_if_present(pointer_name, FileAccess::Untrusted)? {
        Some(pointer) => {
            let mut text = String::new();
            pointer.take(65).read_to_string(&mut text)?;
            let pointer_id = text
                .strip_suffix('\n')
                .ok_or_else(|| invalid(&project.join(pointer_name), "invalid project pointer"))?;
            validate_project_id(pointer_id)?;
            if pointer_id != id {
                return Err(invalid(
                    &project.join(pointer_name),
                    "pointer names another project",
                ));
            }
        }
        None => {
            if let Some(state) = open_dir_if_present(&root, ".orchestry".as_ref())?
                && has_legacy_state(&state)?
            {
                return Err(invalid(
                    &project,
                    "legacy state present; run orch import --dry-run",
                ));
            }
        }
    }
    let record = match open_external_dir(traversal_root, data_home, &project, &project_stat)? {
        Some(home) => read_record(&home, &id)?,
        None => None,
    };
    let home_default = data_home.join(id);
    let destination = override_dir.or(record.as_deref()).unwrap_or(&home_default);
    if let Some(recorded) = &record
        && override_dir.is_some_and(|requested| requested != recorded)
    {
        return Err(invalid(recorded, "project record disagrees with override"));
    }
    if !destination
        .to_str()
        .is_some_and(|path| path.len() < 4096 && !path.contains(['\n', '\r', '\0']))
    {
        return Err(invalid(
            destination,
            "data location cannot be a project record",
        ));
    }
    if let Some(data) = open_external_dir(traversal_root, destination, &project, &project_stat)? {
        check_private(&data)?;
        if let Some(lock) = data.open_file_if_present("orch.lock", FileAccess::Untrusted)? {
            check_private(&lock)?;
        }
    }

    // The next phase needs a durable binding scoped to the locked destination
    // itself. An R107 record belongs to one data home and cannot supply it.
    // Stop even for a matching pointer: it does not attest to the R34 owner.
    Err(invalid(
        destination,
        "durable project ownership is required before publication",
    ))
}

#[cfg(test)]
mod tests;
