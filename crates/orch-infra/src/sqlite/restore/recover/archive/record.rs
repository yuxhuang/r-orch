//! The recovery record of an archive import: what preflight and confirmation
//! fixed and the marker has no room for. [`super::writer`] writes it.
use crate::{
    data_dir::confined::{ConfinedDir, ConfinedError, FileAccess},
    sqlite::{
        Result,
        restore::recover::{refused, scratch},
    },
};
use nix::sys::stat::{FileStat, fstat};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, Read},
};

/// The one private scratch directory of an import, outside the seven members.
pub(super) const SCRATCH: &str = "archive-recovery";
pub(super) const NAME: &str = "record.json";
/// The extracted and verified backup, beside the record.
pub(super) const INPUT: &str = "input";
pub(super) const FORMAT: u32 = 1;
/// Room for the ids of more than two million tasks.
pub(super) const MAX_BYTES: u64 = 64 << 20;

/// The kernel boot that supplied the confirmation's device numbers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub(in crate::sqlite::restore) struct BootId(String);

impl TryFrom<String> for BootId {
    type Error = &'static str;

    fn try_from(mut id: String) -> std::result::Result<Self, Self::Error> {
        if !crate::clock::valid_boot_id(&id) {
            return Err("invalid boot id");
        }
        id.make_ascii_lowercase();
        Ok(Self(id))
    }
}

impl BootId {
    pub(in crate::sqlite::restore) fn current() -> Result<Self> {
        #[cfg(target_os = "linux")]
        {
            Self::from_current(crate::clock::linux_boot_id())
        }
        #[cfg(not(target_os = "linux"))]
        Err(refused("the current boot id is unavailable"))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn from_current(source: io::Result<String>) -> Result<Self> {
        let id = source.map_err(|_| refused("the current boot id is unreadable or malformed"))?;
        Self::try_from(id).map_err(|_| refused("the current boot id is malformed"))
    }
}

/// One filesystem object, by device and inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::sqlite::restore) struct Identity {
    device: nix::libc::dev_t,
    inode: nix::libc::ino_t,
}

impl Identity {
    pub(in crate::sqlite::restore) fn of(stat: &FileStat) -> Self {
        Self {
            device: stat.st_dev,
            inode: stat.st_ino,
        }
    }

    /// Compare a current observation with one persisted at confirmation.
    pub(super) fn matches_confirmation(self, confirmed: Self, same_boot: bool) -> bool {
        self.inode == confirmed.inode && (!same_boot || self.device == confirmed.device)
    }
}

/// A directory as it was confirmed: its canonical path and what stood there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::sqlite::restore) struct Place {
    pub(in crate::sqlite::restore) path: String,
    pub(in crate::sqlite::restore) identity: Identity,
}

/// What one of the two discovery names may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::sqlite::restore) enum Expected {
    /// Preflight found this file there with the expected mapping.
    #[serde(rename = "present")]
    Present(Identity),
    /// Preflight found nothing, and no file of this import's is bound yet.
    #[serde(rename = "absent")]
    Absent,
    /// Preflight found nothing; this file was staged to be published there.
    #[serde(rename = "staged")]
    Staged(Identity),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::sqlite::restore) struct Record {
    pub(in crate::sqlite::restore) format: u32,
    pub(in crate::sqlite::restore) boot_id: BootId,
    /// With `archive_sha256`, what binds the record to its marker.
    pub(in crate::sqlite::restore) project_id: String,
    pub(in crate::sqlite::restore) archive_sha256: String,
    pub(in crate::sqlite::restore) data_dir: Place,
    pub(in crate::sqlite::restore) project_dir: Place,
    pub(in crate::sqlite::restore) data_home: Place,
    /// `<data home>/projects`, the parent of the project record.
    pub(in crate::sqlite::restore) projects: Identity,
    pub(in crate::sqlite::restore) project_record: Expected,
    pub(in crate::sqlite::restore) pointer: Expected,
    /// The task ids of the verified backup, which an alias is judged against.
    pub(in crate::sqlite::restore) task_ids: Vec<String>,
    /// The workspaces that were confirmed, by exact name.
    pub(in crate::sqlite::restore) adoptions: BTreeMap<String, Identity>,
}

/// The scratch directory, if one stands. It must be this user's and private.
pub(super) fn private_scratch(root: &ConfinedDir) -> Result<Option<ConfinedDir>> {
    let Some(dir) = scratch(root, SCRATCH)? else {
        return Ok(None);
    };
    let stat = fstat(&dir).map_err(io::Error::from)?;
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o7777 != 0o700 {
        return Err(refused(format_args!(
            "{SCRATCH} is not this user's private directory"
        )));
    }
    Ok(Some(dir))
}

/// The scratch directory and the record in it, read without following a link or
/// crossing a mount. Its absence refuses: a marker stands only beside one.
pub(super) fn read(root: &ConfinedDir) -> Result<(ConfinedDir, Record)> {
    let missing = || refused("the recovery record is missing");
    let dir = private_scratch(root)?.ok_or_else(missing)?;
    let file = match dir.open_file_no_mount(NAME, FileAccess::Untrusted) {
        Ok(file) => file,
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Err(missing()),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(refused("the recovery record is larger than its bound"));
    }
    // The parser's message can repeat text from the file, so it is dropped.
    let record: Record =
        serde_json::from_slice(&bytes).map_err(|_| refused("it is not one recovery record"))?;
    if record.format != FORMAT {
        return Err(refused("the recovery record's format is not known"));
    }
    Ok((dir, record))
}
