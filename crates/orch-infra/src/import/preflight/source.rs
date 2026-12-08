//! What the importer may ask of the source directory: a bounded listing of one level,
//! and the kind of a listed name without following it (R103). Nothing here builds a
//! path; every call takes a descriptor and one name the listing gave.
use crate::data_dir::confined::ConfinedDir;
use crate::import::memory::{Budget, ByteRadix, Mechanism, MemoryFailure, Reservation};
use nix::dir::Dir;
use nix::fcntl::{AtFlags, OFlag, openat};
use nix::sys::stat::{Mode, SFlag, fstatat};
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;

/// What a listed name is, read with `AT_SYMLINK_NOFOLLOW`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Regular { links: u64 },
    Directory,
    Symlink,
    Fifo,
    Socket,
    CharDevice,
    BlockDevice,
    Other,
}

impl Kind {
    /// R103: a file where the table expects one has exactly one hard link.
    pub(super) fn why_not_file(self) -> Option<&'static str> {
        match self {
            Self::Regular { links: 1 } => None,
            Self::Regular { .. } => Some("a file with more than one hard link"),
            Self::Directory => Some("a directory where a file is expected"),
            Self::Symlink => Some("a symbolic link"),
            Self::Fifo => Some("a FIFO"),
            Self::Socket => Some("a socket"),
            Self::CharDevice | Self::BlockDevice => Some("a device"),
            Self::Other => Some("a special file"),
        }
    }
    pub(super) fn why_not_directory(self) -> Option<&'static str> {
        match self {
            Self::Directory => None,
            Self::Regular { .. } => Some("a file where a directory is expected"),
            Self::Symlink => Some("a symbolic link"),
            Self::Fifo => Some("a FIFO"),
            Self::Socket => Some("a socket"),
            Self::CharDevice | Self::BlockDevice => Some("a device"),
            Self::Other => Some("a special file"),
        }
    }
}

#[allow(
    clippy::useless_conversion,
    reason = "st_nlink is narrower than u64 on some targets"
)]
pub(super) fn kind(dir: &ConfinedDir, name: &OsStr) -> io::Result<Kind> {
    let stat = fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    Ok(
        match SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT {
            SFlag::S_IFREG => Kind::Regular {
                links: u64::from(stat.st_nlink),
            },
            SFlag::S_IFDIR => Kind::Directory,
            SFlag::S_IFLNK => Kind::Symlink,
            SFlag::S_IFSOCK => Kind::Socket,
            SFlag::S_IFCHR => Kind::CharDevice,
            SFlag::S_IFBLK => Kind::BlockDevice,
            SFlag::S_IFIFO => Kind::Fifo,
            _ => Kind::Other,
        },
    )
}

/// Escalation 19: the listing metadata of the whole preflight is admitted at most this
/// many bytes in total, whatever the selected memory limit is.
pub(super) const METADATA_LIMIT: u64 = 671_088_640;
const ENTRY_FIXED: u64 = 704;
const ENTRY_PER_NAME_BYTE: u64 = 6;
// The listing's own sort workspace is not charged separately: the entry's slot in the
// names vector and the radix scratch for that entry stay inside what it was admitted at.
const _: () = assert!(
    std::mem::size_of::<OsString>() as u64 + ByteRadix::SCRATCH_BYTES_PER_KEY <= ENTRY_FIXED
);

/// Why one more listed entry was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Admission {
    /// The independent aggregate maximum, or the checked sum itself, was passed.
    /// `observed` is the sum that would have been charged, when it fits a `u64`.
    Maximum { observed: Option<u64> },
    /// The invocation's selected ledger could not take the charge.
    Memory(MemoryFailure),
}

/// The listing metadata of one preflight: `704 + 6 x name bytes` for every entry of every
/// listing, once, summed with checked arithmetic. Each charge is taken before the name is
/// copied, on the selected ledger as `Mechanism::Metadata` and against the independent
/// maximum. The reservation lives until `into_reservation` hands it to the last owner of
/// the listed names; nothing releases it earlier.
#[derive(Debug)]
pub(super) struct Metadata {
    budget: Budget,
    limit: u64,
    charged: u64,
    held: Option<Reservation>,
}

impl Metadata {
    pub(super) fn new(budget: Budget, limit: u64) -> Self {
        Self {
            budget,
            limit,
            charged: 0,
            held: None,
        }
    }

    /// The charge of one entry. `None` on overflow.
    pub(super) fn entry_charge(name_bytes: usize) -> Option<u64> {
        u64::try_from(name_bytes)
            .ok()?
            .checked_mul(ENTRY_PER_NAME_BYTE)?
            .checked_add(ENTRY_FIXED)
    }

    #[cfg(test)]
    pub(super) fn charged(&self) -> u64 {
        self.charged
    }

    /// Lets a test reach the running sum's overflow without a 2^64-byte listing.
    #[cfg(test)]
    pub(super) fn with_charged(mut self, charged: u64) -> Self {
        self.charged = charged;
        self
    }

    /// Admits one entry: equality with either limit fits, one byte more refuses, and
    /// nothing is charged for a refused entry.
    pub(super) fn admit(&mut self, name_bytes: usize) -> Result<(), Admission> {
        let charge = Self::entry_charge(name_bytes).ok_or(Admission::Maximum { observed: None })?;
        let total = self.charged.checked_add(charge);
        let Some(total) = total.filter(|total| *total <= self.limit) else {
            return Err(Admission::Maximum { observed: total });
        };
        match &mut self.held {
            Some(held) => held.grow(charge),
            None => self
                .budget
                .reserve(Mechanism::Metadata, charge)
                .map(|reservation| self.held = Some(reservation)),
        }
        .map_err(Admission::Memory)?;
        self.charged = total;
        Ok(())
    }

    pub(super) fn into_reservation(self) -> Option<Reservation> {
        self.held
    }
}

/// The names of one directory level, sorted by bytes. `over` says that the listing had
/// more entries than the caller's budget allowed; no more than `budget` names are
/// kept, however long the directory is. `refused` says that the metadata admission
/// stopped the listing; the names read so far are of no use and are dropped by the caller.
#[derive(Debug)]
pub(super) struct Listing {
    pub(super) names: Vec<OsString>,
    pub(super) over: bool,
    pub(super) refused: Option<Admission>,
}

/// `ConfinedDir::list` reads a whole directory into memory, which is the wrong
/// shape for a source that is not the owner's word. This stops at the budget, and
/// admits each name to `metadata` before it is copied.
pub(super) fn list_bounded(
    dir: &ConfinedDir,
    budget: u64,
    metadata: &mut Metadata,
) -> io::Result<Listing> {
    // A fresh open description keeps this iterator's offset its own.
    let fd = openat(
        dir.as_fd(),
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let mut reader = Dir::from_fd(fd).map_err(io::Error::from)?;
    let mut names = Vec::new();
    let mut over = false;
    for entry in reader.iter() {
        let entry = entry.map_err(io::Error::from)?;
        let name = OsStr::from_bytes(entry.file_name().to_bytes());
        if name == "." || name == ".." {
            continue;
        }
        if names.len() as u64 >= budget {
            over = true;
            break;
        }
        if let Err(refused) = metadata.admit(name.len()) {
            return Ok(Listing {
                names,
                over: false,
                refused: Some(refused),
            });
        }
        names.push(name.to_owned());
    }
    ByteRadix::sort(&mut names, |name| name.as_bytes());
    Ok(Listing {
        names,
        over,
        refused: None,
    })
}

/// Fixed-name membership with the same entry admission as list_bounded, without
/// retaining the other names or allocating a sorting workspace. A match does not
/// stop enumeration: an over-limit directory must still refuse.
pub(super) fn contains_bounded(
    dir: &ConfinedDir,
    needle: &OsStr,
    budget: u64,
) -> io::Result<(bool, bool)> {
    let fd = openat(
        dir.as_fd(),
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let mut reader = Dir::from_fd(fd).map_err(io::Error::from)?;
    let mut count = 0;
    let mut found = false;
    for entry in reader.iter() {
        let entry = entry.map_err(io::Error::from)?;
        let name = OsStr::from_bytes(entry.file_name().to_bytes());
        if name == "." || name == ".." {
            continue;
        }
        if count >= budget {
            return Ok((found, true));
        }
        count += 1;
        found |= name == needle;
    }
    Ok((found, false))
}

#[cfg(test)]
mod membership_tests {
    use super::*;

    use crate::import::memory::MemoryLimit;
    use std::os::unix::ffi::OsStringExt;

    fn metadata(limit: u64) -> (Budget, Metadata) {
        let budget = Budget::new(limit.to_string().parse::<MemoryLimit>().unwrap());
        (budget.clone(), Metadata::new(budget, METADATA_LIMIT))
    }

    #[test]
    fn listing_byte_order_matches_stable_sort_with_long_prefix_and_raw_names() {
        let root = tempfile::tempdir().unwrap();
        let mut expected: Vec<OsString> = (0..1000)
            .rev()
            .map(|n| format!("{}{:04}.json", "p".repeat(200), n).into())
            .collect();
        expected.extend([
            "a-b.json".into(),
            "a.json".into(),
            "a.yaml".into(),
            "é".into(),
            OsString::from_vec(vec![255]),
            OsString::from_vec(vec![255, 1]),
        ]);
        for name in &expected {
            std::fs::write(root.path().join(name), b"").unwrap();
        }
        expected.sort();
        let dir = ConfinedDir::open(root.path()).unwrap();
        let (_, mut meta) = metadata(1 << 30);
        let listing = list_bounded(&dir, expected.len() as u64, &mut meta).unwrap();
        assert!(!listing.over);
        assert_eq!(listing.names, expected);
        let (_, mut meta) = metadata(1 << 30);
        let limited = list_bounded(&dir, 17, &mut meta).unwrap();
        assert!(limited.over);
        assert_eq!(limited.names.len(), 17);
        assert!(limited.names.windows(2).all(|pair| pair[0] <= pair[1]));
        let (_, mut meta) = metadata(1 << 30);
        let empty = list_bounded(&dir, 0, &mut meta).unwrap();
        assert!(empty.over);
        assert!(empty.names.is_empty());
    }

    #[test]
    fn listing_sort_workspace_needs_nothing_beyond_the_admitted_charge() {
        let root = tempfile::tempdir().unwrap();
        let names: Vec<String> = (0..300).rev().map(|n| format!("n{n:04}")).collect();
        for name in &names {
            std::fs::write(root.path().join(name), b"").unwrap();
        }
        let dir = ConfinedDir::open(root.path()).unwrap();
        let exact = names.len() as u64 * Metadata::entry_charge(5).unwrap();
        // The selected limit is exactly the listing's admission: the sort has no room of
        // its own and does not ask for any.
        let (budget, mut meta) = metadata(exact);
        let listing = list_bounded(&dir, 1000, &mut meta).unwrap();
        assert!(listing.refused.is_none(), "{:?}", listing.refused);
        assert_eq!(budget.remaining().unwrap(), 0);
        assert_eq!(meta.charged(), exact);
        let per_key = std::mem::size_of::<OsString>() as u64 + ByteRadix::SCRATCH_BYTES_PER_KEY;
        assert!(
            listing.names.len() as u64 * per_key <= meta.charged(),
            "slots and sort scratch fit inside what the listing was admitted at"
        );
        let mut expected = names.clone();
        expected.sort();
        assert!(
            listing
                .names
                .iter()
                .map(|n| n.as_bytes())
                .eq(expected.iter().map(|n| n.as_bytes()))
        );
        // One byte less is refused by the ledger before the sort is reached.
        let (_, mut meta) = metadata(exact - 1);
        let refused = list_bounded(&dir, 1000, &mut meta).unwrap();
        assert!(matches!(refused.refused, Some(Admission::Memory(_))));
        assert_eq!(refused.names.len(), names.len() - 1);
    }

    #[test]
    fn membership_preserves_listing_limit_without_collecting_names() {
        let root = tempfile::tempdir().unwrap();
        let dir = ConfinedDir::open(root.path()).unwrap();
        for budget in [0, 1, 2, 3, 4] {
            for name in ["a", "b", "c"] {
                if budget == 0 {
                    std::fs::write(root.path().join(name), b"").unwrap();
                }
            }
            for needle in ["a", "b", "c", "missing"] {
                let mut metadata = Metadata::new(Budget::new(Default::default()), METADATA_LIMIT);
                let listing = list_bounded(&dir, budget, &mut metadata).unwrap();
                let (found, over) = contains_bounded(&dir, OsStr::new(needle), budget).unwrap();
                assert_eq!(over, listing.over);
                if !over {
                    assert_eq!(found, listing.names.iter().any(|n| n == needle));
                }
            }
        }
    }
}
