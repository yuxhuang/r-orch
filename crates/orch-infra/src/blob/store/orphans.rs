//! Bounded observation of final object names for issue 391, and what one step of adopting the
//! unregistered ones answers. Nothing here removes a file.
use super::{BlobHash, DiskBlobStore, Result, is_missing};
use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
use nix::dir::OwningIter;
use std::collections::VecDeque;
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

/// What one listing page saw. An object that is in no counter and not in `aged` has a name
/// that is not an object's, in the shard where it lies.
#[derive(Debug, Default, Clone)]
pub(crate) struct OrphanPage {
    /// Objects whose file is at least seven days old, registered or not.
    pub(crate) aged: Vec<BlobHash>,
    /// Younger than seven days.
    pub(crate) recent: usize,
    /// Dated in the future, or not a single-link regular file.
    pub(crate) unknown: usize,
    /// Gone between the listing and the look.
    pub(crate) missing: usize,
    /// Entries and shards that could not be read.
    pub(crate) errors: usize,
    /// A shard, or the rest of one, was not listed.
    pub(crate) coverage_gap: bool,
}

/// Where one adoption pass over the object tree stands. A new value starts at the root of the
/// tree. Dropping it abandons the pass and nothing else.
#[derive(Default)]
pub struct BlobAdoptionPass {
    pub(crate) scan: Option<OrphanScan>,
    /// A listed page whose registrations are still to be read.
    pub(crate) listed: Option<OrphanPage>,
    /// Unregistered objects awaiting the current naming window.
    pub(crate) candidates: VecDeque<BlobHash>,
    /// Candidate order survives an interrupted observation or another pass.
    pub(crate) window: Option<(std::sync::Arc<Vec<BlobHash>>, usize)>,
    pub(crate) partial: bool,
    pub(crate) ended: bool,
    pub(crate) registration_after: Option<String>,
    pub(crate) registration_remaining: Option<Vec<BlobHash>>,
    pub(crate) identity: std::sync::Arc<()>,
}

impl std::fmt::Debug for BlobAdoptionPass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobAdoptionPass").finish_non_exhaustive()
    }
}

/// What one step of an adoption pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobAdoption {
    /// Registration comparison or the naming walk is still in progress.
    Checking,
    /// One listing page. The `candidates` are old enough and have no registration; the other
    /// counts are those of the page.
    Page {
        candidates: usize,
        registered: usize,
        recent: usize,
        unknown: usize,
        missing: usize,
        errors: usize,
    },
    /// One candidate, which this pass does not look at again.
    Object(BlobAdoptionOutcome),
    /// The listing ended, and the next step starts a new pass. `partial`: a part of the tree
    /// could not be listed.
    Complete { partial: bool },
}

/// What became of one candidate. Only `Adopted` changed anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobAdoptionOutcome {
    /// Registered in the caller's project, for the sweep to age and retire.
    Adopted,
    /// A project registered it since the listing.
    Registered,
    /// Rows name it and no project registers it. This is damage and is left as it is.
    Named,
    /// A pending `blob.delete` intent already decides about it.
    Pending,
    /// The file is gone.
    Missing,
    /// The bytes are not those of the name.
    Corrupt,
    /// The file is over the object limit.
    Oversized,
    /// The file could not be opened or read as an object.
    Unreadable,
    /// The object's name could not be made durable. A later pass tries again.
    Unsynced,
    /// The object tree changed, or a check is over its budget. A later pass looks again.
    Deferred,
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
    /// directories. An empty page can still have a continuation. A shard that
    /// cannot be read is counted and the listing goes on. The hashes are
    /// observations, never removal authority.
    pub(crate) fn page(&mut self) -> Option<OrphanPage> {
        if self.stack.is_empty() {
            return None;
        }
        let mut page = OrphanPage::default();
        for _ in 0..SCAN_STEPS {
            let Some(shard) = self.stack.last_mut() else {
                break;
            };
            let Some(entry) = shard.entries.next() else {
                self.stack.pop();
                continue;
            };
            let Ok(entry) = entry else {
                // A stream that failed need not end by itself.
                page.errors += 1;
                page.coverage_gap = true;
                self.stack.pop();
                continue;
            };
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            if shard.prefix.len() == 4 {
                if observe(shard, name, self.now, &mut page).is_err() {
                    page.errors += 1;
                }
            } else if name.len() == 2
                && name
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                let prefix = format!("{}{name}", shard.prefix);
                match shard.dir.open_dir_no_mount(name) {
                    Ok(child) => match Shard::open(child, prefix) {
                        Ok(child) => self.stack.push(child),
                        Err(_) => {
                            page.errors += 1;
                            page.coverage_gap = true;
                        }
                    },
                    Err(e)
                        if ignorable(&e)
                            || matches!(&e, ConfinedError::Io(e) if e.kind() == io::ErrorKind::NotADirectory) =>
                        {}
                    Err(_) => {
                        page.errors += 1;
                        page.coverage_gap = true;
                    }
                }
            }
        }
        Some(page)
    }
}

fn observe(shard: &Shard, name: &str, now: SystemTime, page: &mut OrphanPage) -> Result<()> {
    let Ok(hash) = name.parse::<BlobHash>() else {
        return Ok(());
    };
    if !name.starts_with(&shard.prefix) {
        return Ok(());
    }
    let opened = shard
        .dir
        .check_file(name, FileAccess::Untrusted)
        .and_then(|()| shard.dir.open_file_no_mount(name, FileAccess::Untrusted));
    let file = match opened {
        Ok(file) => file,
        Err(e) if is_missing(&e) => {
            page.missing += 1;
            return Ok(());
        }
        Err(e) if ignorable(&e) => {
            page.unknown += 1;
            return Ok(());
        }
        Err(e) => return Err(e.into()),
    };
    // The file's time only delays adoption. It counts nothing towards the unnamed days.
    match now.duration_since(file.metadata()?.modified()?) {
        Ok(age) if age >= GRACE => page.aged.push(hash),
        Ok(_) => page.recent += 1,
        Err(_) => page.unknown += 1,
    }
    Ok(())
}

fn ignorable(error: &ConfinedError) -> bool {
    is_missing(error)
        || matches!(
            error,
            ConfinedError::Symlink(_) | ConfinedError::WrongType(_) | ConfinedError::HardLink(_)
        )
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_is_gone_before_the_look_is_counted_as_missing() {
        let temp = tempfile::tempdir().expect("temporary folder");
        let name = BlobHash::of(b"listed and then removed").to_string();
        let dir = ConfinedDir::open(temp.path()).expect("invented shard");
        let shard = Shard::open(dir, name[..4].to_owned()).expect("open the shard");
        let mut page = OrphanPage::default();
        observe(&shard, &name, SystemTime::now(), &mut page).expect("look at the name");
        assert_eq!(
            (page.missing, page.unknown, page.recent, page.aged.len()),
            (1, 0, 0, 0)
        );
    }
}
