//! Custody of a source between the CLI's reporting and confirmed passes.
use nix::sys::stat::fstat;
use orch_infra::data_dir::confined::ConfinedDir;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, Weak, atomic::AtomicBool};

/// The original selection, its canonical path, and the directory opened there.
/// The open description prevents its inode from being reused during consent.
pub(super) struct SourceBinding {
    requested: PathBuf,
    canonical: PathBuf,
    root: ConfinedDir,
}

impl SourceBinding {
    pub(super) fn open(requested: &Path, canonical: &Path) -> Option<Self> {
        let bound = Self {
            requested: requested.to_owned(),
            canonical: canonical.to_owned(),
            root: ConfinedDir::open(canonical).ok()?,
        };
        bound.is_current(requested).then_some(bound)
    }

    pub(super) fn matches_path(&self, canonical: &Path) -> bool {
        canonical == self.canonical
    }

    pub(super) fn is_current(&self, requested: &Path) -> bool {
        ConfinedDir::open(&self.canonical).is_ok_and(|root| self.admits(requested, &root))
    }

    pub(super) fn admits(&self, requested: &Path, opened: &ConfinedDir) -> bool {
        requested == self.requested
            && requested
                .canonicalize()
                .is_ok_and(|path| path == self.canonical)
            && matches!(
                (fstat(&self.root), fstat(opened)),
                (Ok(held), Ok(opened))
                    if (held.st_dev, held.st_ino) == (opened.st_dev, opened.st_ino)
            )
    }
}

type Pending = (Weak<AtomicBool>, SourceBinding);

// The reviewed facade exposes the cancellation Arc on both calls. Its identity
// distinguishes attempts whose paths match. The CLI runs one conversation, then
// exits. A consumed answer releases the slot at once. A declined question's
// binding is swept at the next invocation or closed when the CLI exits.
static PENDING: Mutex<Vec<Pending>> = Mutex::new(Vec::new());

pub(super) fn take(attempt: &Arc<AtomicBool>, confirmed: bool) -> Option<SourceBinding> {
    let mut pending = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
    pending.retain(|(owner, _)| owner.strong_count() != 0);
    if !confirmed {
        return None;
    }
    let owner = Arc::downgrade(attempt);
    let index = pending.iter().position(|(key, _)| key.ptr_eq(&owner))?;
    Some(pending.swap_remove(index).1)
}

pub(super) fn keep(attempt: &Arc<AtomicBool>, binding: SourceBinding) {
    let mut pending = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
    let owner = Arc::downgrade(attempt);
    if !pending.iter().any(|(key, _)| key.ptr_eq(&owner)) {
        pending.push((owner, binding));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_reporting_attempt_consumes_its_binding() {
        let temp = tempfile::tempdir().unwrap();
        let canonical = temp.path().canonicalize().unwrap();
        let first = Arc::new(AtomicBool::new(false));
        let second = Arc::new(AtomicBool::new(false));
        let standalone = Arc::new(AtomicBool::new(false));

        for attempt in [&first, &second] {
            keep(
                attempt,
                SourceBinding::open(&canonical, &canonical).unwrap(),
            );
        }
        assert!(take(&standalone, true).is_none());
        assert!(take(&second, true).is_some());
        assert!(take(&first, true).is_some());
        assert!(take(&first, true).is_none());
    }
}
