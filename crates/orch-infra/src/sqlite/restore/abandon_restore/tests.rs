//! Invented data only. The members are plain bytes, which nothing here gives to
//! SQLite, and the real swap, stopped where a case says, leaves the layouts.
use super::super::{
    Confirmation, Generations, Preconditions, Staged, marker,
    swap::{Record, swap_at},
};
use super::*;
use crate::{
    blob::BlobHash,
    data_dir::{
        DataDir, Holder, LockKind, backup::restore::Kind, confined::ConfinedDir,
        stopped::tests::snapshot,
    },
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

const STAGING: &str = "restore-staging-0123456789abcdef0123456789abcdef";
const PRE_RESTORE: &str = "pre-restore-20260101T000000.000000000Z";
const GENERATION_ID: &str = "synthetic-generation2";
const STAGED_DATABASE: &[u8] = b"staged database";

const EVERY: &[&str] = &[
    "orch.db",
    "orch.db-wal",
    "orch.db-shm",
    "blobs",
    "repos",
    "spool",
    "generation",
];
/// A state that was closed cleanly and never had a `generation` file, so that
/// one staged member replaces nothing.
const CLOSED: &[&str] = &["orch.db", "blobs", "repos", "spool"];

/// The inode, mode and bytes of everything at and below the live members.
type State = BTreeMap<PathBuf, (u64, u32, Vec<u8>)>;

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

fn state(root: &Path) -> State {
    let mut found = State::new();
    let mut pending: Vec<PathBuf> = EVERY.iter().map(|name| root.join(name)).collect();
    while let Some(path) = pending.pop() {
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        let bytes = if metadata.is_dir() {
            pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            Vec::new()
        } else {
            fs::read(&path).unwrap()
        };
        let name = path.strip_prefix(root).unwrap().to_owned();
        found.insert(name, (metadata.ino(), metadata.mode(), bytes));
    }
    found
}

/// A data directory as a swap left it, with its lock free.
struct Stopped {
    temp: tempfile::TempDir,
    /// The live members before the swap.
    before: State,
    /// How many steps the swap took.
    taken: usize,
}

impl Stopped {
    /// The swap fails at its step numbered `stop`, or runs whole.
    fn new(kind: Kind, live: &[&str], stop: Option<usize>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
        let root = temp.path().join("data");
        for name in ["orch.db", "orch.db-wal", "orch.db-shm", "generation"] {
            if live.contains(&name) {
                private(&root.join(name), format!("replaced {name}").as_bytes());
            }
        }
        for name in ["blobs", "repos", "spool"] {
            private(&root.join(name).join("replaced"), name.as_bytes());
        }
        let staging = root.join(STAGING);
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
        private_dirs(&root.join("backups").join(PRE_RESTORE));
        let before = state(&root);

        let unread = ConfinedDir::open(temp.path()).unwrap();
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
        let mut taken = 0;
        let swapped = swap_at(&data, &pre, &record, &staged, &mut |_| {
            if stop == Some(taken) {
                return Err(io::Error::other("synthetic stop"));
            }
            taken += 1;
            Ok(())
        });
        // It failed exactly where it was told to.
        assert_eq!(swapped.is_ok(), stop != Some(taken));
        drop(data);
        Self {
            temp,
            before,
            taken,
        }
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

    fn marker_path(&self) -> PathBuf {
        self.root().join(marker::NAME)
    }

    fn marker(&self) -> Marker {
        Marker::decode(&fs::read(self.marker_path()).unwrap()).unwrap()
    }

    fn turn_back(&self) {
        let mut marker = self.marker();
        marker.direction = Direction::Back;
        private(&self.marker_path(), &marker.encode().unwrap());
    }

    /// One rename of the swap, made or taken back by hand.
    fn by_hand(&self, (phase, name): (Phase, &str), back: bool) {
        let (from, to) = match phase {
            Phase::Out => (self.root(), self.replaced()),
            Phase::In => (self.staging(), self.root()),
        };
        let (from, to) = if back { (to, from) } else { (from, to) };
        fs::rename(from.join(name), to.join(name)).unwrap();
    }

    fn guard(&self) -> StoppedGuard {
        StoppedGuard::acquire(&self.root()).unwrap()
    }

    fn abandon(&self) -> Result<bool> {
        abandon(self.guard(), &holder())
    }

    /// Abandon, naming each step and failing the one numbered `failing`.
    fn traced(&self, failing: Option<usize>) -> (Result<bool>, Vec<String>) {
        let known: Vec<(u64, &str)> = [
            (self.root(), "root"),
            (self.staging(), "staging"),
            (self.replaced(), "replaced"),
            (self.root().join("backups"), "backups"),
        ]
        .into_iter()
        .filter_map(|(path, name)| Some((fs::metadata(path).ok()?.ino(), name)))
        .collect();
        let sync = |fd: &std::os::fd::BorrowedFd<'_>| {
            let held = nix::sys::stat::fstat(fd).unwrap().st_ino;
            let name = known.iter().find(|k| k.0 == held).map_or("file", |k| k.1);
            format!("sync {name}")
        };
        let mut trace = Vec::new();
        let result = abandon_at(self.guard(), &holder(), &mut |step| {
            trace.push(match &step {
                Step::Cleanup(recover::Step::Sync(fd)) => format!("cleanup {}", sync(fd)),
                Step::Cleanup(recover::Step::Remove(_)) => "cleanup remove".into(),
                Step::Swap(swap::Step::WriteMarker) => "write marker".into(),
                Step::Swap(swap::Step::PublishMarker) => "publish marker".into(),
                Step::Swap(swap::Step::Move(phase, name)) => format!("undo {phase:?} {name}"),
                Step::Swap(swap::Step::Sync(fd)) => sync(fd),
                Step::EmptyStaging => "empty staging".into(),
                Step::RemoveStaging => "remove staging".into(),
                Step::RemoveReplaced => "remove replaced".into(),
                Step::RemoveMarker => "remove marker".into(),
            });
            if failing == Some(trace.len() - 1) {
                return Err(io::Error::other("synthetic stop"));
            }
            Ok(())
        });
        (result, trace)
    }

    /// The replaced state whole and unchanged, and nothing left of the restore.
    #[track_caller]
    fn assert_restored(&self, case: &str) {
        assert_eq!(state(&self.root()), self.before, "{case}");
        for path in [self.marker_path(), self.staging(), self.replaced()] {
            assert!(!path.exists(), "{case}: {path:?} is left");
        }
        for entry in fs::read_dir(self.root()).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(!name.starts_with(marker::NAME), "{case}: {name} is left");
        }
    }

    /// Everything but the holder record, which every run publishes.
    fn untouched(&self) -> impl PartialEq + std::fmt::Debug {
        let mut entries = snapshot(self.temp.path());
        assert!(entries.remove(Path::new("data/orch.lock")).is_some());
        entries
    }
}

/// The swaps: how each kind of restore and of replaced state goes.
const SWAPS: [(Kind, &[&str]); 3] = [
    (Kind::Full, EVERY),
    (Kind::DatabaseOnly, EVERY),
    (Kind::Full, CLOSED),
];

#[test]
fn every_stop_of_a_swap_is_abandoned_to_the_replaced_state_unchanged() {
    for (kind, live) in SWAPS {
        let whole = Stopped::new(kind, live, None).taken;
        for stop in 0..=whole {
            let case = format!("{kind:?} {live:?}, stop {stop}");
            let swapped = Stopped::new(kind, live, (stop < whole).then_some(stop));
            let marked = swapped.marker_path().exists();
            // The marker is published by the swap's third step.
            assert_eq!(marked, stop > 2, "{case}");
            let left = swapped.untouched();
            assert_eq!(swapped.abandon().unwrap(), marked, "{case}");
            if marked {
                swapped.assert_restored(&case);
                assert!(!swapped.abandon().unwrap(), "{case}");
                swapped.assert_restored(&case);
            } else {
                // Scratch without a marker is the sweep's.
                assert_eq!(swapped.untouched(), left, "{case}");
            }
        }
    }
}

/// An abandonment that the tests stop: the swap it undoes, and the step at
/// which that swap had itself stopped.
struct Interrupted {
    kind: Kind,
    live: &'static [&'static str],
    cut: Option<usize>,
    /// Every step of the whole abandonment, in order, as [`step_name`] has it.
    steps: &'static [&'static str],
}

/// The traced step numbered `index` as it reads in a test name.
fn step_name(index: usize, step: &str) -> String {
    let step = step.replace(|c: char| !c.is_ascii_alphanumeric(), "_");
    format!("at_{index:02}_{}", step.to_ascii_lowercase())
}

impl Interrupted {
    fn swapped(&self) -> Stopped {
        Stopped::new(self.kind, self.live, self.cut)
    }

    fn case(&self) -> String {
        format!("{:?} {:?}, cut {:?}", self.kind, self.live, self.cut)
    }

    /// Holds `steps` to what a whole abandonment does, so that none of them can
    /// be left without its stop.
    #[track_caller]
    fn assert_lists_every_step(&self) {
        let case = self.case();
        let (result, trace) = self.swapped().traced(None);
        // Without this an abandonment that does nothing has no step to stop.
        assert!(result.expect(&case), "{case}");
        let taken: Vec<String> = trace
            .iter()
            .enumerate()
            .map(|(index, step)| step_name(index, step))
            .collect();
        assert_eq!(taken, self.steps, "{case}");
    }

    /// Stops the abandonment at the step `name`, and runs it again.
    #[track_caller]
    fn assert_finished_after_a_stop_at(&self, name: &str) {
        let steps = self.steps.len();
        let stop = self.steps.iter().position(|step| *step == name);
        let stop = stop.expect("a listed step");
        let case = format!("{}, stop {stop}", self.case());
        let swapped = self.swapped();
        let (result, trace) = swapped.traced(Some(stop));
        let error = result.expect_err(&case).to_string();
        assert!(error.contains("synthetic stop"), "{case}: {error}");
        assert_eq!(trace.len(), stop + 1, "{case}");
        assert_eq!(step_name(stop, &trace[stop]), name, "{case}");
        // Only the last step, the sync of its removal, has no marker.
        let marked = swapped.marker_path().exists();
        assert_eq!(marked, stop + 1 < steps, "{case}");
        // Past the unlink the reversal is complete and not refused.
        assert_eq!(error.contains("may not be durable"), !marked, "{case}");
        assert_eq!(
            error.contains("the replaced state is back"),
            !marked,
            "{case}"
        );
        assert!(!error.contains("refused"), "{case}: {error}");
        if marked && swapped.marker().direction == Direction::Back {
            let root = ConfinedDir::open(&swapped.root()).expect(&case);
            let refused = admit(&root, Command::Continue)
                .expect_err(&case)
                .to_string();
            assert!(refused.contains("--abandon"), "{case}: {refused}");
        }
        assert_eq!(swapped.abandon().expect(&case), marked, "{case}");
        swapped.assert_restored(&case);
    }
}

/// One test for a stop at each step of one abandonment, named after the step and
/// with a data directory of its own.
macro_rules! stops {
    ($module:ident, $kind:expr, $live:expr, $cut:expr, [$($step:ident),+ $(,)?]) => {
        mod $module {
            use super::*;

            const ABANDONMENT: Interrupted = Interrupted {
                kind: $kind,
                live: $live,
                cut: $cut,
                steps: &[$(stringify!($step)),+],
            };

            #[test]
            fn the_stops_listed_here_are_every_step_of_a_whole_abandonment() {
                ABANDONMENT.assert_lists_every_step();
            }

            $(
                #[test]
                fn $step() {
                    ABANDONMENT.assert_finished_after_a_stop_at(stringify!($step));
                }
            )+
        }
    };
}

/// Stopping the abandonment of a whole swap leaves every layout of the way back.
/// The full restore of every member also starts from a marker with nothing moved
/// and from the middle of the phase out.
mod an_abandonment_stopped_at_any_step_is_finished_by_running_it_again {
    use super::*;

    stops!(
        full_with_nothing_moved,
        Kind::Full,
        EVERY,
        Some(3),
        [
            at_00_cleanup_sync_root,
            at_01_cleanup_sync_root,
            at_02_write_marker,
            at_03_sync_file,
            at_04_publish_marker,
            at_05_sync_root,
            at_06_sync_replaced,
            at_07_sync_staging,
            at_08_sync_root,
            at_09_empty_staging,
            at_10_remove_staging,
            at_11_sync_root,
            at_12_remove_replaced,
            at_13_sync_backups,
            at_14_remove_marker,
            at_15_sync_root,
        ]
    );

    stops!(
        full_from_the_middle_of_the_phase_out,
        Kind::Full,
        EVERY,
        Some(10),
        [
            at_00_cleanup_sync_root,
            at_01_cleanup_sync_root,
            at_02_write_marker,
            at_03_sync_file,
            at_04_publish_marker,
            at_05_sync_root,
            at_06_sync_replaced,
            at_07_sync_staging,
            at_08_sync_root,
            at_09_undo_out_orch_db_wal,
            at_10_sync_replaced,
            at_11_sync_root,
            at_12_undo_out_orch_db,
            at_13_sync_replaced,
            at_14_sync_root,
            at_15_empty_staging,
            at_16_remove_staging,
            at_17_sync_root,
            at_18_remove_replaced,
            at_19_sync_backups,
            at_20_remove_marker,
            at_21_sync_root,
        ]
    );

    stops!(
        full_after_a_whole_swap,
        Kind::Full,
        EVERY,
        None,
        [
            at_00_cleanup_sync_root,
            at_01_cleanup_sync_root,
            at_02_write_marker,
            at_03_sync_file,
            at_04_publish_marker,
            at_05_sync_root,
            at_06_sync_replaced,
            at_07_sync_staging,
            at_08_sync_root,
            at_09_undo_in_generation,
            at_10_sync_root,
            at_11_sync_staging,
            at_12_undo_in_spool,
            at_13_sync_root,
            at_14_sync_staging,
            at_15_undo_in_repos,
            at_16_sync_root,
            at_17_sync_staging,
            at_18_undo_in_blobs,
            at_19_sync_root,
            at_20_sync_staging,
            at_21_undo_in_orch_db,
            at_22_sync_root,
            at_23_sync_staging,
            at_24_undo_out_generation,
            at_25_sync_replaced,
            at_26_sync_root,
            at_27_undo_out_spool,
            at_28_sync_replaced,
            at_29_sync_root,
            at_30_undo_out_repos,
            at_31_sync_replaced,
            at_32_sync_root,
            at_33_undo_out_blobs,
            at_34_sync_replaced,
            at_35_sync_root,
            at_36_undo_out_orch_db_shm,
            at_37_sync_replaced,
            at_38_sync_root,
            at_39_undo_out_orch_db_wal,
            at_40_sync_replaced,
            at_41_sync_root,
            at_42_undo_out_orch_db,
            at_43_sync_replaced,
            at_44_sync_root,
            at_45_empty_staging,
            at_46_remove_staging,
            at_47_sync_root,
            at_48_remove_replaced,
            at_49_sync_backups,
            at_50_remove_marker,
            at_51_sync_root,
        ]
    );

    stops!(
        database_only_after_a_whole_swap,
        Kind::DatabaseOnly,
        EVERY,
        None,
        [
            at_00_cleanup_sync_root,
            at_01_cleanup_sync_root,
            at_02_write_marker,
            at_03_sync_file,
            at_04_publish_marker,
            at_05_sync_root,
            at_06_sync_replaced,
            at_07_sync_staging,
            at_08_sync_root,
            at_09_undo_in_generation,
            at_10_sync_root,
            at_11_sync_staging,
            at_12_undo_in_spool,
            at_13_sync_root,
            at_14_sync_staging,
            at_15_undo_in_orch_db,
            at_16_sync_root,
            at_17_sync_staging,
            at_18_undo_out_generation,
            at_19_sync_replaced,
            at_20_sync_root,
            at_21_undo_out_spool,
            at_22_sync_replaced,
            at_23_sync_root,
            at_24_undo_out_orch_db_shm,
            at_25_sync_replaced,
            at_26_sync_root,
            at_27_undo_out_orch_db_wal,
            at_28_sync_replaced,
            at_29_sync_root,
            at_30_undo_out_orch_db,
            at_31_sync_replaced,
            at_32_sync_root,
            at_33_empty_staging,
            at_34_remove_staging,
            at_35_sync_root,
            at_36_remove_replaced,
            at_37_sync_backups,
            at_38_remove_marker,
            at_39_sync_root,
        ]
    );

    stops!(
        full_over_a_closed_state,
        Kind::Full,
        CLOSED,
        None,
        [
            at_00_cleanup_sync_root,
            at_01_cleanup_sync_root,
            at_02_write_marker,
            at_03_sync_file,
            at_04_publish_marker,
            at_05_sync_root,
            at_06_sync_replaced,
            at_07_sync_staging,
            at_08_sync_root,
            at_09_undo_in_generation,
            at_10_sync_root,
            at_11_sync_staging,
            at_12_undo_in_spool,
            at_13_sync_root,
            at_14_sync_staging,
            at_15_undo_in_repos,
            at_16_sync_root,
            at_17_sync_staging,
            at_18_undo_in_blobs,
            at_19_sync_root,
            at_20_sync_staging,
            at_21_undo_in_orch_db,
            at_22_sync_root,
            at_23_sync_staging,
            at_24_undo_out_spool,
            at_25_sync_replaced,
            at_26_sync_root,
            at_27_undo_out_repos,
            at_28_sync_replaced,
            at_29_sync_root,
            at_30_undo_out_blobs,
            at_31_sync_replaced,
            at_32_sync_root,
            at_33_undo_out_orch_db,
            at_34_sync_replaced,
            at_35_sync_root,
            at_36_empty_staging,
            at_37_remove_staging,
            at_38_sync_root,
            at_39_remove_replaced,
            at_40_sync_backups,
            at_41_remove_marker,
            at_42_sync_root,
        ]
    );
}

#[test]
fn the_steps_follow_the_order_of_r138() {
    let swapped = Stopped::new(Kind::Full, EVERY, None);
    let temporary = format!("{}.tmp-{}", marker::NAME, "1".repeat(32));
    private(&swapped.root().join(temporary), b"{");

    let (result, trace) = swapped.traced(None);
    assert!(result.unwrap());

    let mut expected: Vec<String> = [
        "cleanup sync root",
        "cleanup remove",
        "cleanup sync root",
        "write marker",
        "sync file",
        "publish marker",
        "sync root",
        // What a stopped run before this one may still owe.
        "sync replaced",
        "sync staging",
        "sync root",
    ]
    .map(String::from)
    .into();
    for name in ["generation", "spool", "repos", "blobs", "orch.db"] {
        expected.extend([
            format!("undo In {name}"),
            "sync root".into(),
            "sync staging".into(),
        ]);
    }
    for name in EVERY.iter().rev() {
        expected.extend([
            format!("undo Out {name}"),
            "sync replaced".into(),
            "sync root".into(),
        ]);
    }
    expected.extend(
        [
            "empty staging",
            "remove staging",
            "sync root",
            "remove replaced",
            "sync backups",
            "remove marker",
            "sync root",
        ]
        .map(String::from),
    );
    assert_eq!(trace, expected);
    swapped.assert_restored("whole");
}

#[test]
fn an_abandonment_at_its_end_removes_what_is_left_of_the_scratch_unread() {
    type Change = fn(&Stopped);
    let cases: [(&str, Change); 4] = [
        ("part of staging gone", |s| {
            fs::remove_file(s.staging().join("orch.db")).unwrap();
            symlink("missing", s.staging().join("unknown")).unwrap();
        }),
        ("staging gone", |s| fs::remove_dir_all(s.staging()).unwrap()),
        ("both directories gone", |s| {
            fs::remove_dir_all(s.staging()).unwrap();
            fs::remove_dir(s.replaced()).unwrap();
        }),
        ("backups gone", |s| {
            fs::remove_dir_all(s.staging()).unwrap();
            fs::remove_dir_all(s.root().join("backups")).unwrap();
        }),
    ];
    for (case, change) in cases {
        // Nothing has moved, so the replaced state is whole.
        let swapped = Stopped::new(Kind::Full, EVERY, Some(3));
        swapped.turn_back();
        change(&swapped);
        assert!(swapped.abandon().unwrap(), "{case}");
        swapped.assert_restored(case);
    }
}

type Change = fn(&Stopped);

#[test]
fn a_refused_layout_or_marker_changes_nothing_and_publishes_the_holder() {
    let cases: [(&str, Kind, Change, &str); 10] = [
        (
            "forward with staging gone",
            Kind::Full,
            |s| fs::remove_dir(s.staging()).unwrap(),
            "staging is gone; use --continue",
        ),
        (
            "back with staging gone before the end",
            Kind::Full,
            |s| {
                s.turn_back();
                fs::remove_dir(s.staging()).unwrap();
            },
            "staging is absent before abandonment has ended",
        ),
        (
            "a log beside the database that moved in",
            Kind::Full,
            |s| private(&s.root().join("orch.db-wal"), b"planted"),
            "unexpected placement for orch.db-wal",
        ),
        (
            "another name in staging",
            Kind::Full,
            |s| private(&s.staging().join("other"), b"planted"),
            "unexpected name in staging",
        ),
        (
            "another name aside",
            Kind::Full,
            |s| private(&s.replaced().join("other"), b"planted"),
            "unexpected name in pre-restore",
        ),
        (
            "a replaced member gone",
            Kind::Full,
            |s| fs::remove_file(s.replaced().join("orch.db")).unwrap(),
            "unexpected placement for orch.db",
        ),
        (
            "a link aside",
            Kind::Full,
            |s| {
                let aside = s.replaced().join("orch.db-wal");
                fs::remove_file(&aside).unwrap();
                symlink(s.temp.path(), aside).unwrap();
            },
            "symbolic link refused",
        ),
        (
            "a kept member in staging",
            Kind::DatabaseOnly,
            |s| private_dirs(&s.staging().join("repos")),
            "unexpected placement for repos",
        ),
        (
            "a truncated marker",
            Kind::Full,
            |s| private(&s.marker_path(), b"{\"format\":1"),
            "it is not one marker",
        ),
        (
            "a newer marker",
            Kind::Full,
            |s| private(&s.marker_path(), b"{\"format\":9}"),
            "a newer orch wrote it, in format 9",
        ),
    ];
    for (case, kind, change, expected) in cases {
        let swapped = Stopped::new(kind, EVERY, None);
        change(&swapped);
        let before = swapped.untouched();
        fs::write(swapped.root().join("orch.lock"), b"stale").unwrap();
        let (result, trace) = swapped.traced(None);
        let error = result.expect_err(case).to_string();
        assert!(error.contains(expected), "{case}: {error}");
        assert!(trace.is_empty(), "{case}: {trace:?}");
        assert_eq!(swapped.untouched(), before, "{case}");
        assert_eq!(
            fs::read(swapped.root().join("orch.lock")).unwrap(),
            serde_json::to_vec(&holder()).unwrap(),
            "{case}"
        );
    }

    // A whole archive marker over the same restore is refused as such.
    let swapped = Stopped::new(Kind::Full, EVERY, None);
    let archive =
        marker::archive::ArchiveMarker::new(swapped.marker(), "prj_test1", &"9a".repeat(32))
            .unwrap()
            .encode()
            .unwrap();
    private(&swapped.marker_path(), &archive);
    let before = swapped.untouched();
    let error = swapped.abandon().unwrap_err().to_string();
    assert!(
        error.ends_with("its format number is an archive import's"),
        "{error}"
    );
    assert_eq!(swapped.untouched(), before);
}

/// The removal takes the file that was read, not whatever bears its name, and
/// its bytes do not stand for it.
#[test]
fn a_marker_put_in_place_of_the_one_read_stays() {
    for same_bytes in [false, true] {
        let swapped = Stopped::new(Kind::Full, EVERY, None);
        let mut changed = false;
        let mut planted = Vec::new();
        let error = abandon_at(swapped.guard(), &holder(), &mut |step| {
            // The first step after the read, and the one before the removal.
            let now = if same_bytes {
                matches!(step, Step::EmptyStaging)
            } else {
                matches!(step, Step::RemoveMarker)
            };
            if now {
                planted = if same_bytes {
                    fs::read(swapped.marker_path()).unwrap()
                } else {
                    b"another".to_vec()
                };
                fs::rename(swapped.marker_path(), swapped.temp.path().join("read")).unwrap();
                private(&swapped.marker_path(), &planted);
                changed = true;
            }
            Ok(())
        })
        .unwrap_err()
        .to_string();
        assert!(changed, "{same_bytes}");
        assert!(
            error.contains("the marker changed after it was read"),
            "{same_bytes}: {error}"
        );
        assert_eq!(fs::read(swapped.marker_path()).unwrap(), planted);
    }
}

/// R138 moves the members of each phase in their order. A layout with a later one
/// moved and an earlier one not is left alone, and the stops beside it are
/// abandoned, also by an abandonment that is stopped and run again.
#[test]
fn a_member_moved_ahead_of_an_earlier_one_is_refused_and_the_stops_beside_it_are_abandoned() {
    for (kind, staged) in [
        (
            Kind::Full,
            &["orch.db", "blobs", "repos", "spool", "generation"][..],
        ),
        (Kind::DatabaseOnly, &["orch.db", "spool", "generation"][..]),
    ] {
        let replaced = EVERY
            .iter()
            .filter(|name| kind == Kind::Full || !matches!(**name, "blobs" | "repos"));
        let moves: Vec<(Phase, &str)> = replaced
            .map(|&name| (Phase::Out, name))
            .chain(staged.iter().map(|&name| (Phase::In, name)))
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
                let swapped = Stopped::new(kind, EVERY, Some(4 + 3 * done));
                swapped.by_hand(later, false);
                if temporary {
                    let name = format!("{}.tmp-{}", marker::NAME, "1".repeat(32));
                    private(&swapped.root().join(name), b"{");
                }
                let before = swapped.untouched();
                fs::write(swapped.root().join("orch.lock"), b"stale").unwrap();
                let (result, trace) = swapped.traced(None);
                let error = result.expect_err(&case).to_string();
                assert!(error.contains(&refusal), "{case}: {error}");
                assert!(trace.is_empty(), "{case}: {trace:?}");
                assert_eq!(swapped.untouched(), before, "{case}");
                assert_eq!(
                    fs::read(swapped.root().join("orch.lock")).unwrap(),
                    serde_json::to_vec(&holder()).unwrap(),
                    "{case}"
                );

                // One rename to either side is a stop of the swap: the skipped
                // member moved as well, or the one ahead of it taken back.
                if complete {
                    swapped.by_hand(earlier, false);
                } else {
                    swapped.by_hand(later, true);
                }
                // Stop behind the first move back, or before the cleanup where
                // nothing had moved.
                let mut moved = false;
                let error = abandon_at(swapped.guard(), &holder(), &mut |step| {
                    if moved || matches!(step, Step::EmptyStaging) {
                        return Err(io::Error::other("synthetic stop"));
                    }
                    moved = matches!(step, Step::Swap(swap::Step::Move(..)));
                    Ok(())
                })
                .expect_err(&case)
                .to_string();
                assert!(error.contains("synthetic stop"), "{case}: {error}");
                assert_eq!(swapped.marker().direction, Direction::Back, "{case}");
                assert!(swapped.abandon().expect(&case), "{case}");
                swapped.assert_restored(&case);
            }
        }
    }
}
