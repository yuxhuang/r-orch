//! Invented data only. The real swap stops before a chosen step, so each legal
//! layout is one that a stop leaves. No child is killed, the members are plain
//! bytes and nothing is opened with SQLite.
use super::super::{
    Confirmation, Generations, Preconditions, Staged,
    finish::finish,
    marker::archive::ArchiveMarker,
    swap::{Record, swap_at},
};
use super::*;
use crate::{
    blob::BlobHash,
    data_dir::{
        LockKind,
        backup::restore::Kind,
        stopped::tests::{Entry, snapshot},
    },
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::PathBuf,
};

const STAGING: &str = "restore-staging-0123456789abcdef0123456789abcdef";
const PRE_RESTORE: &str = "pre-restore-20260101T000000.000000000Z";
const GENERATION_ID: &str = "synthetic-generation2";
const STAGED_DATABASE: &[u8] = b"staged database";
/// How many steps a whole swap has: the marker's four and three for each move.
const FULL_SWAP: usize = 40;
const DATABASE_ONLY_SWAP: usize = 28;

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, PermissionsExt::from_mode(0o600)).unwrap();
}

fn private_dirs(path: &Path) {
    fs::create_dir_all(path).unwrap();
    fs::set_permissions(path, PermissionsExt::from_mode(0o700)).unwrap();
}

/// Every entry below `root` with its mode and bytes, the holder record aside.
fn state(root: &Path) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let stat = fs::symlink_metadata(&path).unwrap();
        let bytes = if stat.is_dir() {
            pending.extend(
                fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
            Vec::new()
        } else {
            fs::read(&path).unwrap()
        };
        let name = path.strip_prefix(root).unwrap().to_owned();
        if name != Path::new("orch.lock") {
            found.insert(name, (stat.mode(), bytes));
        }
    }
    found
}

/// The same with identities and times, so that any write at all shows.
fn untouched(root: &Path) -> BTreeMap<PathBuf, Entry> {
    let mut entries = snapshot(root);
    entries.remove(Path::new("orch.lock"));
    entries
}

fn label(step: &Step<'_>, known: &[(u64, &str)]) -> String {
    let synced = |fd: &BorrowedFd<'_>| {
        let held = nix::sys::stat::fstat(fd).unwrap().st_ino;
        let name = known
            .iter()
            .find(|k| k.0 == held)
            .map_or("another", |k| k.1);
        format!("sync {name}")
    };
    match step {
        Step::Cleanup(recover::Step::Remove(_)) => "remove temporary".into(),
        Step::Move(swap::Step::Move(phase, member)) => format!("{phase:?} {member}"),
        Step::End(finish::Step::RemoveStaging) => "remove staging".into(),
        Step::End(finish::Step::RemoveMarker) => "remove marker".into(),
        Step::Cleanup(recover::Step::Sync(fd))
        | Step::Move(swap::Step::Sync(fd))
        | Step::End(finish::Step::Sync(fd)) => synced(fd),
        Step::Move(step) => format!("unexpected {step:?}"),
    }
}

/// A data directory as a stopped swap leaves it, its lock free again.
struct Restore {
    temp: tempfile::TempDir,
}

impl Restore {
    /// Stop the swap before the step numbered `cut`, or let it run to its end.
    fn new(kind: Kind, cut: Option<usize>) -> Self {
        let restore = Self {
            temp: tempfile::tempdir().unwrap(),
        };
        drop(restore.swapped(kind, cut));
        restore
    }

    fn swapped(&self, kind: Kind, cut: Option<usize>) -> DataDir {
        let data = DataDir::acquire(&self.root(), &holder()).unwrap();
        let root = self.root();
        for name in ["orch.db", "orch.db-wal", "orch.db-shm", "generation"] {
            private(&root.join(name), format!("replaced {name}").as_bytes());
        }
        for name in ["blobs", "repos", "spool"] {
            private(&root.join(name).join("replaced"), name.as_bytes());
        }
        let staging = self.staging();
        private_dirs(&staging);
        private(&staging.join("orch.db"), STAGED_DATABASE);
        private(&staging.join("generation"), GENERATION_ID.as_bytes());
        private_dirs(&staging.join("spool"));
        if kind == Kind::Full {
            for name in ["blobs", "repos"] {
                private_dirs(&staging.join(name));
                private(&staging.join(name).join("staged"), name.as_bytes());
            }
        }
        private_dirs(&self.replaced());

        let unread = ConfinedDir::open(self.temp.path()).unwrap();
        let pre = Preconditions {
            backup: &unread,
            kind,
            schema_version: 0,
            files: &[],
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: true,
            space_checked: true,
            generations: Generations {
                replaced_file: 0,
                replaced_database: 0,
                backup: 0,
            },
            project_directory: None,
        };
        let record = Record {
            backup: "synthetic-backup",
            manifest_sha256: &"ab".repeat(32),
            destination_sha256: &"12".repeat(32),
            confirmation: Confirmation::Yes,
        };
        let staged = Staged {
            directories: crate::sqlite::restore::StageDirectories::fixture(
                data.root(),
                STAGING,
                PRE_RESTORE,
            ),
            directory: STAGING.into(),
            pre_restore: PRE_RESTORE.into(),
            number: 1,
            generation: GENERATION_ID.into(),
            lineage: "cd".repeat(16),
            database_sha256: BlobHash::of(STAGED_DATABASE).to_string(),
            ended: Vec::new(),
        };
        let mut at = 0;
        let result = swap_at(&data, &pre, &record, &staged, &mut |_| {
            if cut == Some(at) {
                return Err(io::Error::other("synthetic stop"));
            }
            at += 1;
            Ok(())
        });
        match cut {
            Some(_) => assert!(result.unwrap_err().to_string().contains("synthetic stop")),
            None => result.unwrap(),
        }
        data
    }

    fn root(&self) -> PathBuf {
        self.temp.path().join("data")
    }

    fn staging(&self) -> PathBuf {
        self.root().join(STAGING)
    }

    fn replaced(&self) -> PathBuf {
        self.root().join("backups").join(PRE_RESTORE)
    }

    fn marker(&self) -> PathBuf {
        self.root().join(marker::NAME)
    }

    fn rewrite_marker(&self, from: &str, to: &str) {
        let text = fs::read_to_string(self.marker()).unwrap();
        assert!(text.contains(from), "{text}");
        private(&self.marker(), text.replace(from, to).as_bytes());
    }

    fn plant_temporary(&self) -> PathBuf {
        let path = self
            .root()
            .join(format!("{}.tmp-{}", marker::NAME, "1".repeat(32)));
        private(&path, b"{");
        path
    }

    fn assert_holder_published(&self) {
        assert_eq!(
            fs::read(self.root().join("orch.lock")).unwrap(),
            serde_json::to_vec(&holder()).unwrap()
        );
    }

    fn known(&self) -> Vec<(u64, &'static str)> {
        [
            (self.root(), "root"),
            (self.staging(), "staging"),
            (self.replaced(), "replaced"),
        ]
        .into_iter()
        .filter_map(|(path, name)| Some((fs::metadata(path).ok()?.ino(), name)))
        .collect()
    }

    /// Continue, naming each step and failing the one numbered `failing`. The
    /// lock is released before this returns.
    fn run(
        &self,
        failing: Option<usize>,
    ) -> (
        std::result::Result<Option<Marker>, ContinueError>,
        Vec<String>,
    ) {
        let known = self.known();
        let mut trace = Vec::new();
        let result = continue_at(&self.root(), &holder(), &mut |step| {
            trace.push(label(&step, &known));
            if failing == Some(trace.len() - 1) {
                return Err(io::Error::other("synthetic stop"));
            }
            Ok(())
        });
        (result.map(|done| done.map(|done| done.marker)), trace)
    }
}

/// What a restore that nothing stops leaves.
fn uninterrupted(kind: Kind) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
    let restore = Restore {
        temp: tempfile::tempdir().unwrap(),
    };
    let data = restore.swapped(kind, None);
    finish(&data).unwrap();
    state(&restore.root())
}

#[test]
fn a_continued_restore_equals_an_uninterrupted_one_from_every_stop_of_the_swap() {
    for (kind, steps) in [
        (Kind::Full, FULL_SWAP),
        (Kind::DatabaseOnly, DATABASE_ONLY_SWAP),
    ] {
        let expected = uninterrupted(kind);
        // From the fourth step on the marker stands.
        for cut in (3..steps).map(Some).chain([None]) {
            let restore = Restore::new(kind, cut);
            restore.plant_temporary();
            let (result, trace) = restore.run(None);
            let marker = result.unwrap().expect("an unfinished restore");
            assert_eq!(marker.generation, GENERATION_ID);
            assert_eq!(marker.confirmation, Confirmation::Yes);
            assert_eq!(state(&restore.root()), expected, "{kind:?} {cut:?}");
            // Every replaced member is aside before a staged one comes in.
            if let Some(first) = trace.iter().position(|step| step.starts_with("In ")) {
                assert!(
                    trace[first..].iter().all(|step| !step.starts_with("Out ")),
                    "{trace:?}"
                );
            }
            // A second run finds nothing unfinished and changes nothing.
            let before = untouched(&restore.root());
            let (again, trace) = restore.run(None);
            assert!(again.unwrap().is_none());
            assert!(trace.is_empty(), "{trace:?}");
            assert_eq!(untouched(&restore.root()), before);
        }
    }
}

#[test]
fn with_no_marker_nothing_is_unfinished_and_the_scratch_stays() {
    for cut in 0..3 {
        let restore = Restore::new(Kind::Full, Some(cut));
        let before = untouched(&restore.root());
        let (result, trace) = restore.run(None);
        assert!(result.unwrap().is_none(), "{cut}");
        assert!(trace.is_empty(), "{cut}: {trace:?}");
        assert_eq!(untouched(&restore.root()), before, "{cut}");
        restore.assert_holder_published();
    }
}

#[test]
fn temporaries_go_first_then_the_moves_out_then_the_moves_in_then_the_end() {
    // Stopped with `orch.db` aside and both of its sidecars still live.
    let restore = Restore::new(Kind::Full, Some(7));
    restore.plant_temporary();
    let (result, trace) = restore.run(None);
    result.unwrap().unwrap();

    let mut expected: Vec<String> = [
        "sync root",
        "remove temporary",
        "sync root",
        "sync staging",
        "sync replaced",
        "sync root",
    ]
    .map(String::from)
    .into();
    for name in [
        "orch.db-wal",
        "orch.db-shm",
        "blobs",
        "repos",
        "spool",
        "generation",
    ] {
        expected.extend([
            format!("Out {name}"),
            "sync root".into(),
            "sync replaced".into(),
        ]);
    }
    for name in ["orch.db", "blobs", "repos", "spool", "generation"] {
        expected.extend([
            format!("In {name}"),
            "sync staging".into(),
            "sync root".into(),
        ]);
    }
    expected.extend(
        [
            "sync replaced",
            "sync root",
            "sync root",
            "remove staging",
            "sync root",
            "remove marker",
            "sync root",
        ]
        .map(String::from),
    );
    assert_eq!(trace, expected);
}

#[test]
fn with_only_the_end_left_the_temporaries_go_after_the_check_and_the_marker_last() {
    for staging_stands in [true, false] {
        let restore = Restore::new(Kind::Full, None);
        if !staging_stands {
            fs::remove_dir(restore.staging()).unwrap();
        }
        restore.plant_temporary();
        let (result, trace) = restore.run(None);
        result.unwrap().unwrap();

        let mut expected = vec![
            "sync replaced",
            "sync root",
            "remove temporary",
            "sync root",
        ];
        if staging_stands {
            expected.extend(["remove staging", "sync root"]);
        }
        expected.extend(["remove marker", "sync root"]);
        assert_eq!(trace, expected, "{staging_stands}");
        assert_eq!(state(&restore.root()), uninterrupted(Kind::Full));
    }
}

#[test]
fn a_continuation_stopped_before_any_of_its_steps_is_finished_by_the_next() {
    for (kind, cut, staging_gone) in [
        (Kind::Full, Some(3), false),
        (Kind::Full, Some(30), false),
        (Kind::Full, None, false),
        (Kind::Full, None, true),
        (Kind::DatabaseOnly, Some(3), false),
    ] {
        let expected = uninterrupted(kind);
        let stopped = || {
            let restore = Restore::new(kind, cut);
            if staging_gone {
                fs::remove_dir(restore.staging()).unwrap();
            }
            restore.plant_temporary();
            restore
        };
        let (result, whole) = stopped().run(None);
        result.unwrap();
        for failing in 0..whole.len() {
            let restore = stopped();
            let before = untouched(&restore.root());
            let (result, trace) = restore.run(Some(failing));
            // A step that fails before anything but syncs has changed nothing.
            if trace[..failing]
                .iter()
                .all(|step| step.starts_with("sync "))
            {
                assert_eq!(untouched(&restore.root()), before, "{failing}");
            }
            let error = result.unwrap_err().to_string();
            let case = format!("{kind:?} {cut:?} {staging_gone} {failing}");
            assert!(error.contains("synthetic stop"), "{case}: {error}");
            assert_eq!(trace, whole[..=failing], "{case}");
            // Only the last sync comes after the marker's removal.
            let last = failing == whole.len() - 1;
            assert_eq!(restore.marker().exists(), !last, "{case}");
            assert_eq!(error.contains("may not be durable"), last, "{case}");

            let (again, _) = restore.run(None);
            assert_eq!(again.unwrap().is_some(), !last, "{case}");
            assert_eq!(state(&restore.root()), expected, "{case}");
        }
    }
}

type Change = fn(&Restore);

#[test]
fn a_refused_continuation_changes_nothing_but_the_holder_record() {
    let cases: [(&str, Kind, Option<usize>, Change, &str); 14] = [
        (
            "a marker of an abandonment",
            Kind::Full,
            Some(7),
            |r| r.rewrite_marker("\"forward\"", "\"back\""),
            "abandonment has begun; use --abandon",
        ),
        (
            "an archive import's marker",
            Kind::Full,
            Some(7),
            |r| {
                let plain = Marker::decode(&fs::read(r.marker()).unwrap()).unwrap();
                let archive = ArchiveMarker::new(plain, "prj_test1", &"9a".repeat(32)).unwrap();
                private(&r.marker(), &archive.encode().unwrap());
            },
            "its format number is an archive import's",
        ),
        (
            "a newer orch's marker",
            Kind::Full,
            Some(7),
            |r| r.rewrite_marker("\"format\":1", "\"format\":9"),
            "a newer orch wrote it, in format 9",
        ),
        (
            "bytes that are no marker",
            Kind::Full,
            Some(7),
            |r| private(&r.marker(), b"{"),
            "it is not one marker",
        ),
        (
            "a log beside the installed database",
            Kind::Full,
            None,
            |r| private(&r.root().join("orch.db-wal"), b"planted"),
            "unexpected placement for orch.db-wal",
        ),
        (
            "installed while a replaced member is live",
            Kind::Full,
            Some(26),
            |r| fs::rename(r.replaced().join("spool"), r.root().join("spool")).unwrap(),
            "orch.db is installed while replaced spool is still live",
        ),
        (
            "an unknown name in staging",
            Kind::Full,
            Some(7),
            |r| private(&r.staging().join("other"), b"planted"),
            "unexpected name in staging",
        ),
        (
            "a staged member gone",
            Kind::Full,
            Some(7),
            |r| fs::remove_file(r.staging().join("generation")).unwrap(),
            "unexpected placement for generation",
        ),
        (
            "no directory for the replaced state",
            Kind::Full,
            None,
            |r| fs::rename(r.replaced(), r.temp.path().join("aside")).unwrap(),
            "the pre-restore directory is absent",
        ),
        (
            "another database",
            Kind::Full,
            None,
            |r| private(&r.root().join("orch.db"), b"staged databasf"),
            "orch.db does not hash",
        ),
        (
            "another database with staging gone",
            Kind::Full,
            None,
            |r| {
                fs::remove_dir(r.staging()).unwrap();
                private(&r.root().join("orch.db"), b"staged databasf");
            },
            "orch.db does not hash",
        ),
        (
            "another generation",
            Kind::Full,
            None,
            |r| private(&r.root().join("generation"), b"synthetic-generation3"),
            "does not hold the marker's generation",
        ),
        (
            "a link at a live name",
            Kind::Full,
            Some(7),
            |r| {
                let aside = r.temp.path().join("spool");
                fs::rename(r.root().join("spool"), &aside).unwrap();
                symlink(aside, r.root().join("spool")).unwrap();
            },
            "symbolic link refused",
        ),
        (
            "a kept member in staging",
            Kind::DatabaseOnly,
            Some(7),
            |r| private_dirs(&r.staging().join("blobs")),
            "unexpected placement for blobs",
        ),
    ];
    for (case, kind, cut, change, expected) in cases {
        let restore = Restore::new(kind, cut);
        change(&restore);
        restore.plant_temporary();
        let before = untouched(&restore.root());
        let (result, trace) = restore.run(None);
        let error = result.expect_err(case).to_string();
        assert!(error.contains(expected), "{case}: {error}");
        // #1358: a newer orch's marker is referred to no manual recovery.
        if expected.starts_with("a newer orch") {
            assert!(!error.contains("manual"), "{case}: {error}");
        }
        assert!(trace.is_empty(), "{case}: {trace:?}");
        assert_eq!(untouched(&restore.root()), before, "{case}");
        restore.assert_holder_published();
    }
}

/// One rename of the swap, made or taken back by hand.
fn by_hand(restore: &Restore, (phase, name): (Phase, &str), back: bool) {
    let (from, to) = match phase {
        Phase::Out => (restore.root(), restore.replaced()),
        Phase::In => (restore.staging(), restore.root()),
    };
    let (from, to) = if back { (to, from) } else { (from, to) };
    fs::rename(from.join(name), to.join(name)).unwrap();
}

/// R138 moves the members of each phase in their order, so no stop leaves a
/// later one moved and an earlier one not.
#[test]
fn a_member_moved_ahead_of_an_earlier_one_is_refused_and_the_stops_beside_it_continue() {
    for (kind, moved_out, moved_in) in [
        (
            Kind::Full,
            &[
                "orch.db",
                "orch.db-wal",
                "orch.db-shm",
                "blobs",
                "repos",
                "spool",
                "generation",
            ][..],
            &["orch.db", "blobs", "repos", "spool", "generation"][..],
        ),
        (
            Kind::DatabaseOnly,
            &[
                "orch.db",
                "orch.db-wal",
                "orch.db-shm",
                "spool",
                "generation",
            ][..],
            &["orch.db", "spool", "generation"][..],
        ),
    ] {
        let expected = uninterrupted(kind);
        let moves: Vec<(Phase, &str)> = moved_out
            .iter()
            .map(|&name| (Phase::Out, name))
            .chain(moved_in.iter().map(|&name| (Phase::In, name)))
            .collect();
        for (done, pair) in moves.windows(2).enumerate() {
            let [earlier, later] = [pair[0], pair[1]];
            if earlier.0 != later.0 {
                continue;
            }
            let refusal = match earlier.0 {
                Phase::Out => format!(
                    "{} is moved out while {} before it is still live",
                    later.1, earlier.1
                ),
                Phase::In => format!(
                    "{} is installed while {} before it is still in staging",
                    later.1, earlier.1
                ),
            };
            for (temporary, complete) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let case = format!("{kind:?} {later:?} {temporary} {complete}");
                // The marker's four steps and three for each move.
                let restore = Restore::new(kind, Some(4 + 3 * done));
                by_hand(&restore, later, false);
                if temporary {
                    restore.plant_temporary();
                }
                let before = untouched(&restore.root());
                let (result, trace) = restore.run(None);
                let error = result.expect_err(&case).to_string();
                assert!(error.contains(&refusal), "{case}: {error}");
                assert!(trace.is_empty(), "{case}: {trace:?}");
                assert_eq!(untouched(&restore.root()), before, "{case}");
                restore.assert_holder_published();
                // `--abandon` has the same admission under a forward marker.
                let root = ConfinedDir::open(&restore.root()).unwrap();
                let error = admit(&root, Command::Abandon).expect_err(&case);
                assert!(error.to_string().contains(&refusal), "{case}: {error}");
                assert_eq!(untouched(&restore.root()), before, "{case}");

                // One rename to either side is a stop of the swap: the skipped
                // member moved as well, or the one ahead of it taken back.
                if complete {
                    by_hand(&restore, earlier, false);
                } else {
                    by_hand(&restore, later, true);
                }
                let (result, _) = restore.run(None);
                result.unwrap().expect(&case);
                assert_eq!(state(&restore.root()), expected, "{case}");
            }
        }
    }
}

#[test]
fn a_held_or_missing_lock_is_refused_and_none_is_created() {
    let restore = Restore::new(Kind::Full, Some(7));
    let guard = StoppedGuard::acquire(&restore.root()).unwrap();
    let before = snapshot(&restore.root());
    let (result, trace) = restore.run(None);
    match result.unwrap_err() {
        ContinueError::Custody(error @ DataDirError::Held(_)) => assert_eq!(error.exit_code(), 4),
        other => panic!("{other}"),
    }
    assert!(trace.is_empty(), "{trace:?}");
    assert_eq!(snapshot(&restore.root()), before);
    drop(guard);

    fs::remove_file(restore.root().join("orch.lock")).unwrap();
    let before = snapshot(&restore.root());
    let (result, trace) = restore.run(None);
    assert!(matches!(
        result,
        Err(ContinueError::Custody(DataDirError::UnfinishedRestore))
    ));
    assert!(trace.is_empty(), "{trace:?}");
    assert_eq!(snapshot(&restore.root()), before);
}

/// Every identity is looked at again before the removal it guards.
#[test]
fn a_file_put_in_place_of_a_held_one_stops_the_continuation() {
    for (at, name, expected) in [
        (
            "remove marker",
            marker::NAME,
            "the marker changed after it was read",
        ),
        ("sync replaced", "orch.lock", "restore continue refused"),
        ("remove marker", "orch.lock", "restore continue refused"),
    ] {
        let restore = Restore::new(Kind::Full, None);
        let temporary = restore.plant_temporary();
        let known = restore.known();
        let path = restore.root().join(name);
        let mut changed = false;
        let error = continue_at(&restore.root(), &holder(), &mut |step| {
            if !changed && label(&step, &known) == at {
                fs::rename(&path, restore.temp.path().join("read")).unwrap();
                private(&path, b"another");
                changed = true;
            }
            Ok(())
        })
        .unwrap_err()
        .to_string();
        assert!(changed, "{at} {name}");
        assert!(error.contains(expected), "{at} {name}: {error}");
        assert!(restore.marker().exists(), "{at} {name}");
        assert_eq!(fs::read(&path).unwrap(), b"another", "{at} {name}");
        assert_eq!(temporary.exists(), at == "sync replaced", "{at} {name}");
    }
}
