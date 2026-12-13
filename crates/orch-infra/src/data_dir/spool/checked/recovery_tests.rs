//! Oversized recovery never holds the spool lock while it reads a record's tail,
//! and fails closed when that read is faulted, raced or killed. Every wait here
//! is a rendezvous, never a timer: a hook parks the reader mid-file, the test
//! persists unrelated work, then releases it.
use super::tests::{fixture, path, record, selected};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};

/// Four tail reads plus the end-of-file read: several chunks to pause between.
const BIG: usize = MAX_FINISH_BYTES + 3 * DIGEST_CHUNK_BYTES + 17;

fn named(run: &str) -> FinishRecordV2 {
    FinishRecordV2 {
        run: run.into(),
        ..record()
    }
}
fn v3(run: &str) -> FinishRecordV3 {
    let mut facts = named(run);
    facts.policy.remove_workspace = false;
    FinishRecordV3 {
        facts,
        decision: DecisionContext::Ordinary,
    }
}
fn oversized(version: u32, len: usize) -> Vec<u8> {
    let head = format!("{{\"version\":{version},\"padding\":\"");
    let mut bytes = head.into_bytes();
    bytes.resize(len, b'x');
    bytes
}
fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn put(temp: &tempfile::TempDir, run: &str, bytes: &[u8]) {
    std::fs::write(path(temp, &named(run)), bytes).unwrap();
}
fn free(spool: &FinishSpool) -> bool {
    spool.serial.try_lock().is_ok()
}

/// Parks the `at`th digest read of any thread until released.
#[derive(Debug)]
struct Pause {
    at: usize,
    calls: AtomicUsize,
    reached: Mutex<Sender<()>>,
    resume: Mutex<Receiver<()>>,
}
impl Hooks for Pause {
    fn run(
        &self,
        step: Step,
        op: &mut dyn FnMut() -> Result<(), SpoolError>,
    ) -> Result<(), SpoolError> {
        if step == Step::Digest && self.calls.fetch_add(1, Ordering::SeqCst) == self.at {
            self.reached.lock().unwrap().send(()).unwrap();
            self.resume.lock().unwrap().recv().unwrap();
        }
        op()
    }
}
fn pause_at(spool: &mut FinishSpool, at: usize) -> (Receiver<()>, Sender<()>) {
    let (reached, parked) = channel();
    let (release, resume) = channel();
    spool.hooks = Box::new(Pause {
        at,
        calls: AtomicUsize::new(0),
        reached: Mutex::new(reached),
        resume: Mutex::new(resume),
    });
    (parked, release)
}

/// Releases a parked reader on drop, so any exit from a test body, a panic
/// included, lets the scoped worker finish instead of stranding the join.
struct Release<'a>(&'a Sender<()>);
impl Drop for Release<'_> {
    fn drop(&mut self) {
        // The receiver outlives the guard; a dead reader has nothing to release.
        let _ = self.0.send(());
    }
}

/// Faults or kills the `at`th digest read.
#[derive(Debug)]
struct Interrupt {
    at: usize,
    kill: bool,
    calls: AtomicUsize,
}
impl Hooks for Interrupt {
    fn run(
        &self,
        step: Step,
        op: &mut dyn FnMut() -> Result<(), SpoolError>,
    ) -> Result<(), SpoolError> {
        if step == Step::Digest && self.calls.fetch_add(1, Ordering::SeqCst) == self.at {
            if self.kill {
                nix::sys::signal::kill(nix::unistd::getpid(), nix::sys::signal::Signal::SIGKILL)
                    .unwrap();
            }
            return Err(io::Error::other("synthetic digest fault").into());
        }
        op()
    }
}

#[test]
fn digest_covers_every_chunk_boundary_for_every_supported_version() {
    for version in [1, 2, 3] {
        for tail in [
            0,
            1,
            DIGEST_CHUNK_BYTES - 1,
            DIGEST_CHUNK_BYTES,
            DIGEST_CHUNK_BYTES + 1,
            3 * DIGEST_CHUNK_BYTES + 5,
        ] {
            let (temp, _root, spool) = fixture();
            let bytes = oversized(version, MAX_FINISH_BYTES + 1 + tail);
            put(&temp, "big", &bytes);
            let s = selected(&spool);
            assert_eq!(s.finish(), &StoredFinish::Damaged);
            assert_eq!(s.byte_len, bytes.len() as u64, "v{version} tail={tail}");
            assert_eq!(s.content_hash, sha256(&bytes), "v{version} tail={tail}");
            spool.acknowledge(&s).unwrap();
            assert!(!path(&temp, &named("big")).exists());
        }
    }
}

#[test]
fn a_persist_progresses_while_selection_hashes_an_oversized_tail() {
    let (temp, _root, mut spool) = fixture();
    let bytes = oversized(3, BIG);
    put(&temp, "big", &bytes);
    let (parked, release) = pause_at(&mut spool, 1);
    let spool = &spool;
    let other = named("other");
    let chosen = std::thread::scope(|scope| {
        let hashing = scope.spawn(|| spool.select());
        parked.recv().unwrap(); // Mid-file: two reads done, more to come.
        let unlocked = free(spool);
        let persisted = unlocked.then(|| spool.write_checked(&other));
        release.send(()).unwrap(); // Release before asserting: a failure must not hang.
        let checked = hashing.join().unwrap().unwrap();
        assert!(unlocked, "oversized recovery held the spool lock");
        persisted.unwrap().unwrap();
        checked.selected.unwrap()
    });
    assert_eq!(chosen.content_hash, sha256(&bytes));
    assert_eq!(std::fs::read(path(&temp, &named("big"))).unwrap(), bytes);
    // Neither record was lost, and the persisted one is whole.
    spool.acknowledge(&chosen).unwrap();
    let next = selected(spool);
    assert_eq!(next.finish(), &StoredFinish::V2(Box::new(other)));
}

#[test]
fn traversal_keeps_order_and_pending_records_while_a_persist_overtakes_the_tail_read() {
    let (temp, _root, mut spool) = fixture();
    for run in ["a", "b", "c"] {
        spool.write_v3(&v3(run)).unwrap();
    }
    let bytes = oversized(3, BIG);
    put(&temp, "big", &bytes);
    let expected = {
        let mut names = spool.finish.list().unwrap();
        names.sort();
        names
    };
    let (parked, release) = pause_at(&mut spool, 1);
    let spool = &spool;
    let other = named("other");
    let (steps, persisted) = std::thread::scope(|scope| {
        let walking = scope.spawn(|| {
            let mut cursor = FinishTraversal::default();
            let mut seen = Vec::new();
            loop {
                let step = spool.traverse(&cursor).unwrap();
                let Some(entry) = &step.entry else {
                    return (seen, step.changed);
                };
                seen.push(entry.as_ref().unwrap().clone());
                cursor = step.cursor;
            }
        });
        parked.recv().unwrap();
        let unlocked = free(spool);
        let persisted = unlocked.then(|| spool.write_checked(&other));
        release.send(()).unwrap();
        let walked = walking.join().unwrap();
        assert!(unlocked, "oversized traversal held the spool lock");
        (walked, persisted.unwrap())
    });
    persisted.unwrap();
    let (seen, changed) = steps;
    assert!(changed, "the persisted record must show as new work");
    let names: Vec<_> = seen.iter().map(|s| OsString::from(&s.name)).collect();
    assert_eq!(names, expected, "inventory order is unchanged");
    let damaged: Vec<_> = seen
        .iter()
        .filter(|s| *s.finish() == StoredFinish::Damaged)
        .collect();
    assert_eq!(damaged.len(), 1);
    assert_eq!(damaged[0].content_hash, sha256(&bytes));
    assert_eq!(seen.len() - 1, 3, "valid v3 records are still yielded");
    assert!(spool.select_exact(&other).unwrap().is_some());
}

#[test]
fn acknowledgement_hashes_unlocked_and_retires_exactly_the_selected_file() {
    let (temp, _root, mut spool) = fixture();
    let bytes = oversized(3, BIG);
    put(&temp, "big", &bytes);
    let chosen = selected(&spool);
    let (parked, release) = pause_at(&mut spool, 1);
    let spool = &spool;
    let other = named("other");
    std::thread::scope(|scope| {
        let acknowledging = scope.spawn(|| spool.acknowledge(&chosen));
        parked.recv().unwrap();
        let unlocked = free(spool);
        let persisted = unlocked.then(|| spool.write_checked(&other));
        release.send(()).unwrap();
        let result = acknowledging.join().unwrap();
        assert!(unlocked, "oversized acknowledgement held the spool lock");
        persisted.unwrap().unwrap();
        result.unwrap();
    });
    assert!(!path(&temp, &named("big")).exists());
    assert_eq!(selected(spool).finish(), &StoredFinish::V2(Box::new(other)));
}

#[test]
fn a_change_or_replacement_during_the_acknowledgement_read_is_a_conflict_that_keeps_the_file() {
    for rename_over in [false, true] {
        let (temp, _root, mut spool) = fixture();
        let bytes = oversized(3, BIG);
        put(&temp, "big", &bytes);
        let chosen = selected(&spool);
        let (parked, release) = pause_at(&mut spool, 1);
        let spool = &spool;
        let target = path(&temp, &named("big"));
        let mut edited = bytes.clone();
        *edited.last_mut().unwrap() = b'y';
        let result = std::thread::scope(|scope| {
            let acknowledging = scope.spawn(|| spool.acknowledge(&chosen));
            parked.recv().unwrap();
            if rename_over {
                // A new file with the *same* bytes: only its identity differs.
                let scratch = target.with_extension("new");
                std::fs::write(&scratch, &bytes).unwrap();
                std::fs::rename(&scratch, &target).unwrap();
            } else {
                std::fs::write(&target, &edited).unwrap();
            }
            release.send(()).unwrap();
            acknowledging.join().unwrap()
        });
        assert!(
            matches!(result, Err(SpoolError::Conflict)),
            "rename_over={rename_over}: {result:?}"
        );
        let kept = std::fs::read(&target).unwrap();
        assert_eq!(kept, if rename_over { bytes } else { edited });
    }
}

#[test]
fn a_concurrent_acknowledgement_of_the_same_record_is_idempotent() {
    let (temp, _root, mut spool) = fixture();
    let bytes = oversized(3, BIG);
    put(&temp, "big", &bytes);
    let chosen = selected(&spool);
    let (parked, release) = pause_at(&mut spool, 1);
    let spool = &spool;
    let target = path(&temp, &named("big"));
    std::thread::scope(|scope| {
        let first = scope.spawn(|| spool.acknowledge(&chosen));
        let release = Release(&release);
        parked.recv().unwrap();
        // A regression that keeps the lock through the read would make a second
        // acknowledgement wait for the parked first one: observe, do not wait.
        let unlocked = free(spool);
        // The second acknowledger runs to completion while the first is parked.
        let second = unlocked.then(|| spool.acknowledge(&chosen));
        let retired = unlocked.then(|| !target.exists());
        drop(release); // Release before asserting or joining: a failure must not hang.
        let first = first.join().unwrap();
        assert!(unlocked, "oversized acknowledgement held the spool lock");
        second.unwrap().unwrap();
        assert_eq!(
            retired,
            Some(true),
            "the second acknowledgement kept the file"
        );
        first.unwrap();
    });
    assert!(spool.select().unwrap().selected.is_none());
}

/// Walk a fresh traversal to its end, returning every entry's outcome.
fn walk(spool: &FinishSpool) -> Vec<Result<SelectedFinish, SpoolError>> {
    let mut cursor = FinishTraversal::default();
    let mut entries = Vec::new();
    loop {
        let step = spool.traverse(&cursor).unwrap();
        cursor = step.cursor;
        match step.entry {
            Some(entry) => entries.push(entry),
            None => return entries,
        }
    }
}

#[test]
fn an_interrupted_tail_read_fails_closed_and_leaves_the_record_recoverable() {
    for at in [0, 1, 4] {
        for operation in ["select", "traverse", "acknowledge"] {
            let context = format!("{operation} at={at}");
            let (temp, _root, mut spool) = fixture();
            let bytes = oversized(3, BIG);
            put(&temp, "big", &bytes);
            let chosen = selected(&spool);
            let interrupt = Interrupt {
                at,
                kill: false,
                calls: AtomicUsize::new(0),
            };
            spool.hooks = Box::new(interrupt);
            let error = match operation {
                "select" => spool.select().err(),
                "traverse" => walk(&spool).into_iter().find_map(Result::err),
                _ => spool.acknowledge(&chosen).err(),
            };
            assert!(
                matches!(error, Some(SpoolError::Io(_))),
                "{context}: {error:?}"
            );
            assert!(free(&spool), "{context} leaked the lock");
            assert_eq!(std::fs::read(path(&temp, &named("big"))).unwrap(), bytes);
            // The failure neither blocks nor loses unrelated persistence.
            let other = v3("other");
            spool.write_v3(&other).unwrap();
            spool.hooks = Box::new(Direct);
            // A retry recovers the record exactly.
            let again = walk(&spool);
            assert_eq!(again.len(), 2, "{context}");
            assert!(again.iter().all(Result::is_ok), "{context}");
            for entry in again {
                spool.acknowledge(&entry.unwrap()).unwrap();
            }
            assert!(spool.select().unwrap().selected.is_none(), "{context}");
        }
    }
}

#[test]
fn digest_crash_child() {
    let Ok(root) = std::env::var("ORCH_DIGEST_CRASH_ROOT") else {
        return;
    };
    let mut spool =
        FinishSpool::open(&ConfinedDir::open(std::path::Path::new(&root)).unwrap()).unwrap();
    spool.hooks = Box::new(Interrupt {
        at: 1,
        kill: true,
        calls: AtomicUsize::new(0),
    });
    let mut cursor = FinishTraversal::default();
    loop {
        let step = spool.traverse(&cursor).unwrap();
        if step.entry.is_none() {
            break;
        }
        cursor = step.cursor;
    }
    panic!("digest hook did not kill the recovering process");
}

#[test]
fn a_kill_during_the_tail_read_loses_nothing_and_recovery_resumes() {
    use std::os::unix::process::ExitStatusExt;
    let (temp, root, spool) = fixture();
    let bytes = oversized(3, BIG);
    put(&temp, "big", &bytes);
    let pending = v3("pending");
    spool.write_v3(&pending).unwrap();
    drop(spool);
    let output = super::super::tests::crash_command(temp.path())
        .args([
            "--exact",
            "data_dir::spool::checked::recovery_tests::digest_crash_child",
        ])
        .env("ORCH_DIGEST_CRASH_ROOT", temp.path())
        .output()
        .unwrap();
    assert_eq!(output.status.signal(), Some(9), "{output:?}");
    assert_eq!(std::fs::read(path(&temp, &named("big"))).unwrap(), bytes);
    let spool = FinishSpool::open(&root).unwrap();
    let recovered: Vec<_> = walk(&spool).into_iter().map(Result::unwrap).collect();
    assert_eq!(recovered.len(), 2);
    assert!(
        recovered
            .iter()
            .any(|s| *s.finish() == StoredFinish::V3(Box::new(pending.clone())))
    );
    for s in &recovered {
        spool.acknowledge(s).unwrap();
    }
    assert!(spool.select().unwrap().selected.is_none());
}
