//! Bounded observation of final object names for issue 391.
use super::{BlobHash, DiskBlobStore, Result, is_missing};
use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use nix::dir::OwningIter;
use std::io;
use std::time::{Duration, SystemTime};

const GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const SCAN_STEPS: usize = 128;

struct Shard {
    dir: ConfinedDir,
    entries: OwningIter,
    prefix: String,
}

impl Shard {
    fn open(dir: ConfinedDir, prefix: String) -> Result<Self> {
        let entries = dir.entries()?.into_iter();
        Ok(Self {
            dir,
            entries,
            prefix,
        })
    }
}

/// A depth-first listing with at most three open directory streams. A new pass
/// starts from the root so entries missed during concurrent changes are revisited.
pub(crate) struct OrphanScan {
    stack: Vec<Shard>,
    now: SystemTime,
}

impl DiskBlobStore {
    pub(crate) fn scan_orphan_objects(&self, now: SystemTime) -> Result<OrphanScan> {
        let blobs = self.sha256.parent_dir()?;
        let root = blobs.open_dir_no_mount("sha256")?;
        if root.identity()? != self.sha256.identity()? {
            return Err(io::Error::other("object directory changed").into());
        }
        Ok(OrphanScan {
            stack: vec![Shard::open(root, String::new())?],
            now,
        })
    }
}

impl OrphanScan {
    /// The budget counts all listing steps, even skipped names and exhausted
    /// directories. An empty page can still have a continuation. Discard the
    /// scan on error. The hashes are observations, never removal authority.
    pub(crate) fn page(&mut self) -> Result<Option<Vec<BlobHash>>> {
        if self.stack.is_empty() {
            return Ok(None);
        }
        let mut aged = Vec::new();
        for _ in 0..SCAN_STEPS {
            let Some(shard) = self.stack.last_mut() else {
                break;
            };
            let Some(entry) = shard.entries.next() else {
                self.stack.pop();
                continue;
            };
            let entry = entry.map_err(io::Error::from)?;
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            if shard.prefix.len() == 4 {
                if let Some(hash) = aged_object(shard, name, self.now)? {
                    aged.push(hash);
                }
            } else if name.len() == 2
                && name
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                match shard.dir.open_dir_no_mount(name) {
                    Ok(child) => {
                        let prefix = format!("{}{name}", shard.prefix);
                        self.stack.push(Shard::open(child, prefix)?);
                    }
                    Err(e)
                        if ignorable(&e)
                            || matches!(&e, ConfinedError::Io(e) if e.kind() == io::ErrorKind::NotADirectory) =>
                        {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(Some(aged))
    }
}

fn aged_object(shard: &Shard, name: &str, now: SystemTime) -> Result<Option<BlobHash>> {
    let Ok(hash) = name.parse::<BlobHash>() else {
        return Ok(None);
    };
    if !name.starts_with(&shard.prefix) {
        return Ok(None);
    }
    let opened = shard
        .dir
        .check_file(name, FileAccess::Untrusted)
        .and_then(|()| shard.dir.open_file_no_mount(name, FileAccess::Untrusted));
    let file = match opened {
        Ok(file) => file,
        Err(e) if ignorable(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let modified = file.metadata()?.modified()?;
    Ok(now
        .duration_since(modified)
        .is_ok_and(|age| age >= GRACE)
        .then_some(hash))
}

fn ignorable(error: &ConfinedError) -> bool {
    is_missing(error)
        || matches!(
            error,
            ConfinedError::Symlink(_) | ConfinedError::WrongType(_) | ConfinedError::HardLink(_)
        )
}
