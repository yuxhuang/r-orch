//! Read-only discovery of a project data directory (spec R33, R107).
//!
//! The record and its refusals are those of `orch-infra`
//! (`data_dir::paths`), which writes it and which this crate may not depend on.

use super::{PointerError, parse_pointer};
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::geteuid;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// R107: the largest record.
const MAX_RECORD_BYTES: u64 = 4096;
const INVALID_ID: &str = "the project id is not 1 to 63 ASCII letters, digits, '_' or '-'";
const RELATIVE_OVERRIDE: &str = "ORCH_DATA_DIR is not an absolute path";
const HOME_UNREADABLE: &str = "the data home cannot be opened as a directory";
const HOME_NOT_PRIVATE: &str = "the data home is not a directory of this user alone";
const PROJECTS_UNREADABLE: &str = "the projects directory cannot be opened";
const PROJECTS_NOT_PRIVATE: &str = "the projects directory is not a directory of this user alone";
const MISSING: &str = "there is no record of this project";
const UNOPENABLE: &str = "it cannot be opened, and no link is followed";
const NOT_REGULAR: &str = "it is not a regular file";
const LINKED: &str = "it has more than one name";
const UNREAD: &str = "it cannot be read";
const TOO_LONG: &str = "it holds more than 4096 bytes";
const NOT_UTF8: &str = "it is not UTF-8";
const NOT_ONE_PATH: &str = "it does not hold one absolute path and a newline";
const UNSAFE_TARGET: &str =
    "the data directory it names could not be opened as a private directory";

#[derive(Debug)]
pub(super) struct Location {
    pub(super) data: PathBuf,
    opened: Option<File>,
    /// Where the daemon keeps `daemon.json` and, when its path is short
    /// enough, the socket.
    pub(super) run: PathBuf,
}

/// R33: `data_dir` is the caller's `ORCH_DATA_DIR`, used as given when
/// absolute. Without it the record of `id` below `data_home` decides, and
/// nothing stands in for a record that is refused.
pub(super) fn locate(
    data_dir: Option<&Path>,
    data_home: &Path,
    id: &str,
) -> Result<Location, PointerError> {
    let (data, opened) = match data_dir {
        Some(path) if path.is_absolute() => (path.to_path_buf(), None),
        Some(path) => return Err(refused(path, RELATIVE_OVERRIDE)),
        None => {
            let (path, dir) = recorded(data_home, id)?;
            (path, Some(dir))
        }
    };
    Ok(Location {
        run: data.join("run"),
        data,
        opened,
    })
}

/// A missing run directory is equivalent to an absent daemon record. A bad
/// project record or unsafe run directory must keep its own diagnostic.
pub(in crate::discovery) enum RunError {
    Absent,
    Refused(PointerError),
}

/// The private data directory of `id`, found as R33 orders from this process's
/// environment.
pub(in crate::discovery) fn open_data_directory(id: &str) -> Result<File, RunError> {
    open_located(id).map(|(_, data)| data)
}

fn open_located(id: &str) -> Result<(Location, File), RunError> {
    let data_dir = std::env::var_os("ORCH_DATA_DIR").map(PathBuf::from);
    let home = match &data_dir {
        Some(_) => PathBuf::new(),
        None => std::env::var_os("ORCH_DATA_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".orchestry/daemons"))
            })
            .ok_or_else(|| {
                RunError::Refused(refused(Path::new("ORCH_DATA_HOME"), HOME_UNREADABLE))
            })?,
    };
    let mut location = locate(data_dir.as_deref(), &home, id).map_err(RunError::Refused)?;
    let data = match location.opened.take() {
        Some(dir) => dir,
        None => private_dir(open_named(&location.data), UNSAFE_TARGET, UNSAFE_TARGET)
            .map_err(|reason| RunError::Refused(refused(&location.data, reason)))?,
    };
    Ok((location, data))
}

pub(in crate::discovery) fn open_run_directory(id: &str) -> Result<File, RunError> {
    let (location, data) = open_located(id)?;
    open_run_below(&data, &location.run)
}

/// `run/` below an opened data directory; `shown` names it in a refusal.
pub(in crate::discovery) fn open_run_below(data: &File, shown: &Path) -> Result<File, RunError> {
    let run = match open_below(data, "run", OFlag::O_DIRECTORY) {
        Err(Errno::ENOENT) => return Err(RunError::Absent),
        result => result,
    };
    const UNSAFE_RUN: &str = "run must be a private directory and no link is followed";
    private_dir(run.map_err(Into::into), UNSAFE_RUN, UNSAFE_RUN)
        .map_err(|reason| RunError::Refused(refused(shown, reason)))
}

fn refused(path: &Path, reason: &'static str) -> PointerError {
    PointerError::Refused {
        path: path.to_path_buf(),
        reason,
    }
}

/// R107: the record of `id`, read from `<data home>/projects/`. Each entry is
/// judged by the descriptor just opened, from the data home down.
fn recorded(data_home: &Path, id: &str) -> Result<(PathBuf, File), PointerError> {
    let projects_path = data_home.join("projects");
    // An id is valid exactly when a pointer can hold it.
    if parse_pointer(format!("{id}\n").as_bytes()).is_none() {
        return Err(refused(&projects_path, INVALID_ID));
    }
    let name = format!("{:x}", Sha256::digest(id.as_bytes()));
    let path = projects_path.join(&name);
    let refuse = |reason| refused(&path, reason);
    let home =
        private_dir(open_named(data_home), HOME_UNREADABLE, HOME_NOT_PRIVATE).map_err(refuse)?;
    let projects = private_dir(
        open_below(&home, "projects", OFlag::O_DIRECTORY).map_err(Into::into),
        PROJECTS_UNREADABLE,
        PROJECTS_NOT_PRIVATE,
    )
    .map_err(refuse)?;
    let file = open_below(&projects, &name, OFlag::empty()).map_err(|error| {
        refuse(match error {
            Errno::ENOENT => MISSING,
            _ => UNOPENABLE,
        })
    })?;
    let meta = file.metadata().map_err(|_| refuse(UNREAD))?;
    if !meta.is_file() {
        return Err(refuse(NOT_REGULAR));
    }
    if meta.nlink() != 1 {
        return Err(refuse(LINKED));
    }
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| refuse(UNREAD))?;
    let named = parse_record(&bytes).map_err(refuse)?;
    let dir = private_dir(open_named(&named), UNSAFE_TARGET, UNSAFE_TARGET).map_err(refuse)?;
    Ok((named, dir))
}

/// Refuse final-component links and avoid waiting for FIFO writers or taking a terminal.
fn read_flags() -> OFlag {
    OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_NOCTTY | OFlag::O_CLOEXEC
}

/// A root the caller or the record names.
/// The open can follow links in earlier path components, including before a trailing slash.
fn open_named(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags((read_flags() | OFlag::O_DIRECTORY).bits())
        .open(path)
}

/// One name below an opened directory.
fn open_below(dir: &File, name: &str, flags: OFlag) -> Result<File, Errno> {
    openat(
        dir,
        name,
        OFlag::O_RDONLY | read_flags() | flags,
        Mode::empty(),
    )
    .map(File::from)
}

/// R29: a directory of this user that nobody else may enter or list.
fn private_dir(
    opened: std::io::Result<File>,
    unreadable: &'static str,
    not_private: &'static str,
) -> Result<File, &'static str> {
    let dir = opened.map_err(|_| unreadable)?;
    let meta = dir.metadata().map_err(|_| unreadable)?;
    if !meta.is_dir() {
        return Err(unreadable);
    }
    if meta.uid() != geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err(not_private);
    }
    Ok(dir)
}

/// R107's record bytes: one absolute path and a newline.
fn parse_record(bytes: &[u8]) -> Result<PathBuf, &'static str> {
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(TOO_LONG);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| NOT_UTF8)?;
    let line = text
        .strip_suffix('\n')
        .filter(|line| !line.contains(['\n', '\r', '\0']))
        .ok_or(NOT_ONE_PATH)?;
    let path = PathBuf::from(line);
    if !path.is_absolute() {
        return Err(NOT_ONE_PATH);
    }
    Ok(path)
}

#[cfg(test)]
mod tests;
