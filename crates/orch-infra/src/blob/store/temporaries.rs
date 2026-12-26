//! R60's temporaries: what a stopped write leaves in `blobs/tmp/`. Inactive: nothing calls it; the
//! `blobs.sweep` job is T15.
use super::{DiskBlobStore, Result, Step};
use crate::blob::scratch::is_generated;
use crate::data_dir::confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess};
use crate::sqlite::DeletionExclusion;
use nix::fcntl::FlockArg;
use nix::sys::stat::fstat;
use std::time::{Duration, SystemTime};
use std::{ffi::OsStr, fs::File, io};

/// A temporary is removed only when it is older than this (R60).
const MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// What one pass over `blobs/tmp/` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporarySweep {
    /// The names it found expired that are gone: unlinked, or already absent at the last check.
    Cleared(usize),
    /// A publisher has a temporary in hand, or deletion is held, for a backup above all. Nothing
    /// was looked at.
    Deferred,
}

impl DiskBlobStore {
    /// Removes the files of `blobs/tmp/` last written more than 24 hours before `now`. Only a regular
    /// file with one link, under a generated name (R101), is removed; anything else is left as it is.
    /// Final objects are not looked at.
    ///
    /// `exclusion` is the daemon's. The age alone does not show that a write was abandoned, so the
    /// pass runs only with no publisher at work and no hold out, and both wait until it is over.
    ///
    /// An entry that cannot be read or unlinked does not stop the rest; the first such error is
    /// returned at the end. A pass that reaches the end of the listing syncs the directory, whether it
    /// cleared anything or not, so that a retry settles what an earlier pass could not.
    pub fn remove_expired_temporaries(
        &self,
        now: SystemTime,
        exclusion: &DeletionExclusion,
    ) -> Result<TemporarySweep> {
        let tmp = self.writable_tmp()?;
        exclusion
            .unless_held(|| self.sweep_temporaries(tmp, now))
            .unwrap_or(Ok(TemporarySweep::Deferred))
    }

    fn sweep_temporaries(&self, tmp: &ConfinedDir, now: SystemTime) -> Result<TemporarySweep> {
        // Held from before the listing until after the sync.
        let _custody = match tmp.lock(FlockArg::LockExclusiveNonblock) {
            Ok(custody) => custody,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(TemporarySweep::Deferred),
            Err(e) => return Err(e.into()),
        };
        check_layout(tmp)?;
        let mut cleared = 0;
        let mut failed = None;
        for name in tmp.list()? {
            if !name.to_str().is_some_and(is_generated) {
                continue;
            }
            match self.clear_if_expired(tmp, &name, now) {
                Ok(gone) => cleared += usize::from(gone),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        let synced = self.hooks.run(Step::SyncRemovals, &mut || Ok(tmp.sync()?));
        match failed {
            Some(e) => Err(e),
            None => synced.map(|()| TemporarySweep::Cleared(cleared)),
        }
    }

    /// Whether the name is gone after this call. The descriptor that judged the file stays open until
    /// the unlink is done, so no other file can take its inode and pass the recheck.
    fn clear_if_expired(&self, tmp: &ConfinedDir, name: &OsStr, now: SystemTime) -> Result<bool> {
        let Some(file) = expired(tmp, name, now)? else {
            return Ok(false);
        };
        let identity = EntryIdentity::of(&file)?;
        let mut gone = false;
        self.hooks.run(Step::RemoveTmp, &mut || {
            gone = tmp.remove_recorded_file(name, identity)?;
            Ok(())
        })?;
        drop(file);
        Ok(gone)
    }
}

/// R102: what is about to be swept is private, still at `blobs/tmp` and behind no mount.
fn check_layout(tmp: &ConfinedDir) -> Result<()> {
    let blobs = tmp.parent_dir()?;
    let data = blobs.parent_dir()?;
    for (parent, name, held) in [(&data, "blobs", &blobs), (&blobs, "tmp", tmp)] {
        let stat = fstat(held).map_err(io::Error::from)?;
        if stat.st_uid != nix::unistd::geteuid().as_raw()
            || stat.st_mode & 0o077 != 0
            || parent.open_dir_no_mount(name)?.identity()? != held.identity()?
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("the sweep needs the private directory it opened at `{name}`"),
            )
            .into());
        }
    }
    Ok(())
}

/// The file at `name`, held open, if it has expired; judged by the descriptor just opened (R102).
fn expired(tmp: &ConfinedDir, name: &OsStr, now: SystemTime) -> Result<Option<File>> {
    // The look before the open is for a socket, which cannot be opened at all.
    let opened = tmp
        .check_file(name, FileAccess::Untrusted)
        .and_then(|()| tmp.open_file(name, FileAccess::Untrusted));
    let file = match opened {
        Ok(file) => file,
        Err(
            ConfinedError::Symlink(_) | ConfinedError::WrongType(_) | ConfinedError::HardLink(_),
        ) => return Ok(None),
        // Published or removed since the listing.
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let age = now.duration_since(file.metadata()?.modified()?);
    if !age.is_ok_and(|age| age > MAX_AGE) {
        return Ok(None);
    }
    Ok(Some(file))
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests {
    use super::super::{BlobError, Hooks, Step};
    use super::*;
    use crate::blob::scratch::generated_name;
    use nix::fcntl::Flock;
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::UnixListener;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    /// A store in a temporary data directory, and its `blobs/tmp/`.
    fn store() -> (tempfile::TempDir, DiskBlobStore, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(temp.path()).unwrap();
        let store = DiskBlobStore::open(&root).unwrap();
        let tmp = temp.path().join("blobs/tmp");
        (temp, store, tmp)
    }

    /// A store over the same data directory whose steps run `hooks`.
    fn hooked(temp: &Path, hooks: impl Hooks + 'static) -> DiskBlobStore {
        let root = ConfinedDir::open(temp).unwrap();
        DiskBlobStore::with_hooks(&root, Box::new(hooks)).unwrap()
    }

    /// One pass with no backup running.
    fn sweep(store: &DiskBlobStore, now: SystemTime) -> Result<TemporarySweep> {
        store.remove_expired_temporaries(now, &DeletionExclusion::default())
    }

    fn cleared(store: &DiskBlobStore, now: SystemTime) -> usize {
        match sweep(store, now).unwrap() {
            TemporarySweep::Cleared(names) => names,
            TemporarySweep::Deferred => panic!("deferred"),
        }
    }

    /// The last-write time every backdated file gets, so that the tests choose `now` and not the clock.
    fn written() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000)
    }

    /// A `now` at which every backdated file has expired.
    fn later() -> SystemTime {
        written() + DAY * 2
    }

    fn date(path: &Path, when: SystemTime) {
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_modified(when).unwrap();
    }

    fn leftover(path: &Path) {
        fs::write(path, b"synthetic").unwrap();
        date(path, written());
    }

    fn exists(path: &Path) -> bool {
        fs::symlink_metadata(path).is_ok()
    }

    fn mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn hex(digit: char) -> String {
        digit.to_string().repeat(32)
    }

    fn entries(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    }

    /// Runs `act` before the chosen step of the store it belongs to.
    struct Before<F>(Step, F);

    impl<F: Fn() + Send + Sync> Hooks for Before<F> {
        fn run(&self, step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()> {
            if step == self.0 {
                (self.1)();
            }
            op()
        }
    }

    /// Records every step, and fails the first `left` runs of one of them without running it.
    struct Fault {
        step: Step,
        left: AtomicUsize,
        seen: Arc<Mutex<Vec<Step>>>,
    }

    impl Hooks for Fault {
        fn run(&self, step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()> {
            self.seen.lock().unwrap().push(step);
            let failing = step == self.step
                && self
                    .left
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
            if failing {
                return Err(BlobError::Io(io::Error::other("injected")));
            }
            op()
        }
    }

    #[test]
    fn an_expired_generated_temporary_is_removed() {
        let (_temp, store, tmp) = store();
        let path = tmp.join(generated_name());
        leftover(&path);
        assert_eq!(cleared(&store, later()), 1);
        assert!(!exists(&path));
        assert_eq!(cleared(&store, later()), 0);
    }

    #[test]
    fn only_a_file_older_than_a_day_is_removed() {
        let (_temp, store, tmp) = store();
        let path = tmp.join(generated_name());
        leftover(&path);
        for now in [
            written() - Duration::from_secs(1),
            written(),
            written() + DAY - Duration::from_nanos(1),
            written() + DAY,
        ] {
            assert_eq!(cleared(&store, now), 0, "{now:?}");
            assert!(exists(&path), "{now:?}");
        }
        assert_eq!(
            cleared(&store, written() + DAY + Duration::from_nanos(1)),
            1
        );
        assert!(!exists(&path));
    }

    #[test]
    fn a_name_outside_the_generated_form_is_kept() {
        let (_temp, store, tmp) = store();
        let generated = "0123456789abcdef0123456789abcdef";
        let names = [
            "notes.txt".to_owned(),
            generated[1..].to_owned(),
            format!("{generated}0"),
            generated.to_uppercase(),
            generated.replace('f', "g"),
            // The 21-character names the checked finish spool once wrote: left for the owner.
            nanoid::nanoid!(),
            "a".repeat(21),
        ];
        for name in &names {
            leftover(&tmp.join(name));
        }
        assert_eq!(cleared(&store, later()), 0);
        for name in &names {
            assert!(exists(&tmp.join(name)), "{name:?}");
        }
    }

    #[test]
    fn links_and_special_entries_are_kept_and_do_not_stop_the_rest() {
        let (temp, store, tmp) = store();
        let canary = temp.path().join("canary");
        leftover(&canary);
        let link = tmp.join(hex('a'));
        symlink(&canary, &link).unwrap();
        let twice = tmp.join(hex('b'));
        fs::hard_link(&canary, &twice).unwrap();
        let directory = tmp.join(hex('c'));
        fs::create_dir(&directory).unwrap();
        let fifo = tmp.join(hex('d'));
        nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRWXU).unwrap();
        // Bound at a short name and moved in: a socket's own path is limited to about 100 bytes.
        let bound = temp.path().join("s");
        let _listener = UnixListener::bind(&bound).unwrap();
        let socket = tmp.join(hex('e'));
        fs::rename(&bound, &socket).unwrap();
        let ordinary = tmp.join(hex('f'));
        leftover(&ordinary);

        // Later than every entry's real time, the special ones' included.
        assert_eq!(cleared(&store, SystemTime::now() + DAY * 2), 1);
        assert!(!exists(&ordinary));
        for path in [&link, &twice, &directory, &fifo, &socket] {
            assert!(exists(path), "{path:?}");
        }
        assert_eq!(fs::read(&canary).unwrap(), b"synthetic");
    }

    #[test]
    fn a_temporary_of_a_live_publisher_is_kept_however_old() {
        let (temp, sweeper, tmp) = store();
        let dir = tmp.clone();
        let writer = hooked(
            temp.path(),
            Before(Step::Publish, move || {
                let live = entries(&dir);
                assert_eq!(live.len(), 1);
                assert!(is_generated(live[0].file_name().unwrap().to_str().unwrap()));
                date(&live[0], written());
                assert_eq!(sweep(&sweeper, later()).unwrap(), TemporarySweep::Deferred);
                assert!(exists(&live[0]));
            }),
        );
        let hash = writer.put(b"synthetic").unwrap();
        assert_eq!(writer.get(&hash).unwrap(), b"synthetic");
        // Custody ended with the publication.
        assert_eq!(cleared(&writer, later()), 0);
    }

    #[test]
    fn a_failed_publication_ends_its_custody() {
        let (temp, sweeper, tmp) = store();
        let writer = hooked(
            temp.path(),
            Fault {
                step: Step::Publish,
                left: AtomicUsize::new(1),
                seen: Arc::default(),
            },
        );
        assert!(writer.put(b"synthetic").is_err());
        assert!(entries(&tmp).is_empty());
        assert_eq!(cleared(&sweeper, later()), 0);
    }

    #[test]
    fn a_backup_hold_defers_the_pass() {
        let (_temp, store, tmp) = store();
        let path = tmp.join(generated_name());
        leftover(&path);
        let exclusion = DeletionExclusion::default();
        let hold = exclusion.hold();
        assert_eq!(
            store
                .remove_expired_temporaries(later(), &exclusion)
                .unwrap(),
            TemporarySweep::Deferred
        );
        assert!(exists(&path));
        drop(hold);
        assert_eq!(
            store
                .remove_expired_temporaries(later(), &exclusion)
                .unwrap(),
            TemporarySweep::Cleared(1)
        );
    }

    #[test]
    fn publishers_and_new_backups_wait_until_the_last_name_is_cleared() {
        let (temp, _store, tmp) = store();
        leftover(&tmp.join(hex('a')));
        leftover(&tmp.join(hex('b')));
        let exclusion = DeletionExclusion::default();
        let (held, was_held) = mpsc::channel();
        let was_held = Arc::new(Mutex::new(was_held));
        let probes = Arc::new(AtomicUsize::new(0));
        let (dir, backup, seen) = (tmp.clone(), exclusion.clone(), probes.clone());
        let waiting = Arc::clone(&was_held);
        let store = hooked(
            temp.path(),
            Before(Step::RemoveTmp, move || {
                let publisher = fs::File::open(&dir).unwrap();
                assert!(
                    Flock::lock(publisher, FlockArg::LockSharedNonblock).is_err(),
                    "a publisher could start during the pass"
                );
                let (backup, held) = (backup.clone(), held.clone());
                std::thread::spawn(move || {
                    let _hold = backup.hold();
                    held.send(()).unwrap();
                });
                assert_eq!(
                    waiting
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_millis(100)),
                    Err(mpsc::RecvTimeoutError::Timeout),
                    "a backup could start during the pass"
                );
                seen.fetch_add(1, Ordering::SeqCst);
            }),
        );
        assert_eq!(
            store
                .remove_expired_temporaries(later(), &exclusion)
                .unwrap(),
            TemporarySweep::Cleared(2)
        );
        assert_eq!(probes.load(Ordering::SeqCst), 2);
        // Both waiting backups get their hold once the pass is over.
        for _ in 0..2 {
            was_held
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    }

    /// An open descriptor pins the inode, so no other file can pass the identity recheck with it.
    #[test]
    fn the_judged_file_stays_open_until_it_is_unlinked() {
        let (temp, _store, tmp) = store();
        let path = tmp.join(generated_name());
        leftover(&path);
        let target = fs::canonicalize(&path).unwrap();
        let open = Arc::new(AtomicBool::new(false));
        let seen = open.clone();
        let store = hooked(
            temp.path(),
            Before(Step::RemoveTmp, move || {
                let held = fs::read_dir("/proc/self/fd")
                    .unwrap()
                    .filter_map(|fd| fs::read_link(fd.ok()?.path()).ok())
                    .any(|link| link == target);
                seen.store(held, Ordering::SeqCst);
            }),
        );
        assert_eq!(cleared(&store, later()), 1);
        assert!(open.load(Ordering::SeqCst));
    }

    #[test]
    fn only_the_private_directory_this_store_opened_is_swept() {
        let (temp, store, tmp) = store();
        let name = generated_name();
        leftover(&tmp.join(&name));
        let refused = |store: &DiskBlobStore| {
            matches!(
                sweep(store, later()),
                Err(BlobError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied
            )
        };
        mode(&tmp, 0o750);
        assert!(refused(&store), "a directory others can read");
        mode(&tmp, 0o700);
        let aside = temp.path().join("blobs/aside");
        fs::rename(&tmp, &aside).unwrap();
        fs::create_dir(&tmp).unwrap();
        mode(&tmp, 0o700);
        assert!(refused(&store), "a directory no longer at its name");
        assert!(exists(&aside.join(&name)));
    }

    #[test]
    fn an_entry_that_cannot_be_read_does_not_stop_the_rest() {
        let (_temp, store, tmp) = store();
        // Listed first, so it is met before the file that can be read.
        let unreadable = tmp.join(hex('0'));
        leftover(&unreadable);
        mode(&unreadable, 0o000);
        let ordinary = tmp.join(hex('f'));
        leftover(&ordinary);
        assert!(sweep(&store, later()).is_err());
        assert!(!exists(&ordinary));
        assert!(exists(&unreadable));
    }

    #[test]
    fn a_failed_unlink_is_reported_and_the_file_kept() {
        let (_temp, store, tmp) = store();
        let path = tmp.join(generated_name());
        leftover(&path);
        mode(&tmp, 0o500);
        let failed = sweep(&store, later());
        mode(&tmp, 0o700);
        assert!(failed.is_err());
        assert!(exists(&path));
        assert_eq!(cleared(&store, later()), 1);
    }

    #[test]
    fn what_a_pass_cleared_is_synced_although_it_fails_and_a_retry_syncs_again() {
        let (temp, _store, tmp) = store();
        let kept = tmp.join(hex('a'));
        let removed = tmp.join(hex('b'));
        leftover(&kept);
        leftover(&removed);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let failing = |step| {
            hooked(
                temp.path(),
                Fault {
                    step,
                    left: AtomicUsize::new(1),
                    seen: seen.clone(),
                },
            )
        };
        let steps = || std::mem::take(&mut *seen.lock().unwrap());

        let store = failing(Step::RemoveTmp);
        assert!(sweep(&store, later()).is_err());
        assert!(exists(&kept) && !exists(&removed));
        assert_eq!(
            steps(),
            [Step::RemoveTmp, Step::RemoveTmp, Step::SyncRemovals]
        );

        // The name goes, the sync fails: the retry has nothing to clear and still syncs.
        let store = failing(Step::SyncRemovals);
        assert!(sweep(&store, later()).is_err());
        assert!(!exists(&kept));
        assert_eq!(steps(), [Step::RemoveTmp, Step::SyncRemovals]);
        assert_eq!(cleared(&store, later()), 0);
        assert_eq!(steps(), [Step::SyncRemovals]);
    }

    #[test]
    fn a_name_gone_since_it_was_judged_counts_as_cleared() {
        let (temp, _store, tmp) = store();
        let path = tmp.join(generated_name());
        leftover(&path);
        let gone = path.clone();
        let store = hooked(
            temp.path(),
            Before(Step::RemoveTmp, move || fs::remove_file(&gone).unwrap()),
        );
        assert_eq!(cleared(&store, later()), 1);
        assert!(!exists(&path));
    }

    #[test]
    fn a_file_put_at_the_name_after_it_was_judged_is_kept() {
        let (temp, _store, tmp) = store();
        let path = tmp.join(hex('a'));
        let substitute = temp.path().join("substitute");
        let (target, source) = (path.clone(), substitute.clone());
        let store = hooked(
            temp.path(),
            Before(Step::RemoveTmp, move || {
                fs::rename(&source, &target).unwrap();
            }),
        );
        leftover(&path);
        fs::write(&substitute, b"substitute").unwrap();
        assert_eq!(cleared(&store, later()), 0);
        assert_eq!(fs::read(&path).unwrap(), b"substitute");
    }

    #[test]
    fn final_objects_are_not_touched() {
        let (_temp, store, _tmp) = store();
        let hash = store.put(b"synthetic").unwrap();
        assert_eq!(cleared(&store, SystemTime::now() + DAY * 30), 0);
        assert_eq!(store.get(&hash).unwrap(), b"synthetic");
    }

    #[test]
    fn a_read_only_store_removes_nothing() {
        let (temp, store, tmp) = store();
        drop(store);
        let path = tmp.join(generated_name());
        leftover(&path);
        let root = ConfinedDir::open(temp.path()).unwrap();
        let read = DiskBlobStore::open_read_only(&root).unwrap();
        assert!(matches!(
            sweep(&read, later()),
            Err(BlobError::Io(e)) if e.kind() == std::io::ErrorKind::PermissionDenied
        ));
        assert!(exists(&path));
    }
}
