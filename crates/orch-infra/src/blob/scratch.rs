//! What a publisher holds while it writes in `blobs/tmp/`: a generated name (R101) and custody that
//! keeps R60's sweep from removing anything until the file is renamed or removed.
use crate::data_dir::confined::{ConfinedDir, ConfinedError};
use nix::fcntl::{Flock, FlockArg};
use std::{fs::File, os::fd::OwnedFd};

/// One new temporary. Every writer of `blobs/tmp/` makes its file here and keeps this until the file
/// is renamed or removed. However old the file's last write is, the sweep defers meanwhile.
pub(crate) struct Scratch {
    pub(crate) name: String,
    pub(crate) file: File,
    // Declared last: released after the file is closed.
    _custody: Flock<OwnedFd>,
}

impl Scratch {
    /// Waits for a sweep in progress.
    pub(crate) fn create(tmp: &ConfinedDir) -> Result<Self, ConfinedError> {
        // Taken before the file exists, so no sweep sees it without custody.
        let custody = tmp.lock(FlockArg::LockShared)?;
        let name = generated_name();
        let file = tmp.create_file(&name)?;
        Ok(Self {
            name,
            file,
            _custody: custody,
        })
    }
}

pub(super) fn generated_name() -> String {
    const HEX: [char; 16] = [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
    ];
    nanoid::nanoid!(32, &HEX)
}

/// R101's form of a generated name, 32 lower-case hex digits: the only one the sweep removes.
pub(super) fn is_generated(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
