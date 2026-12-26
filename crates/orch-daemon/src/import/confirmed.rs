//! Binds a confirmation to the directory it was asked about (#1239).
//!
//! The caller asks between two imports: the first refuses and reports what needs
//! confirming, the second carries the answer. Each opens the source by path, so the
//! first keeps the directory it reported on and the second goes on only while every
//! look reaches that directory. The open handle also keeps its inode from being given
//! to a replacement while the question is open. A later process was asked nothing.
use orch_infra::data_dir::confined::ConfinedDir;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

/// By the requested path, not its resolution: a link put there afterwards resolves
/// elsewhere and must still be held to what was asked.
static ASKED: Mutex<BTreeMap<PathBuf, Arc<ConfinedDir>>> = Mutex::new(BTreeMap::new());

fn asked() -> std::sync::MutexGuard<'static, BTreeMap<PathBuf, Arc<ConfinedDir>>> {
    ASKED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keep the directory a refusal that only a confirmation can lift reported on.
pub(super) fn keep(requested: &Path, reported: ConfinedDir) {
    asked().insert(requested.to_owned(), Arc::new(reported));
}

/// The directory one import is held to; none when nothing was asked.
pub(super) struct Confirmed(Option<Arc<ConfinedDir>>);

impl Confirmed {
    pub(super) fn of(requested: &Path, confirmed: bool) -> Self {
        Self(confirmed.then(|| asked().get(requested).cloned()).flatten())
    }

    /// Whether the import may go on with `opened`. An unreadable identity may not.
    pub(super) fn admits(&self, opened: &ConfinedDir) -> bool {
        use nix::sys::stat::fstat;
        self.0.as_deref().is_none_or(|asked| {
            matches!(
                (fstat(asked), fstat(opened)),
                (Ok(asked), Ok(opened))
                    if (asked.st_dev, asked.st_ino) == (opened.st_dev, opened.st_ino)
            )
        })
    }

    /// The same question for a path the caller is not yet ready to open for use.
    pub(super) fn admits_path(&self, source: &Path) -> bool {
        self.0.is_none() || ConfinedDir::open(source).is_ok_and(|dir| self.admits(&dir))
    }
}
