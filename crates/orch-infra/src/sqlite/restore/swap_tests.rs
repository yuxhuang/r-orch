//! Invented data only. The end step is not built, so every swap leaves its marker.
use super::super::{
    marker::{Confirmation, Direction, MAX_BYTES, Marker},
    swap::{Record, Step, swap, swap_at},
};
use super::*;
use crate::data_dir::{
    DataDirError, RESTORE_MARKER as MARKER,
    stopped::{Database, StoppedGuard, tests::snapshot},
};
use crate::sqlite::entity_router::{EntityRead, Family};

#[path = "swap/archive_tests.rs"]
mod archive_tests;
#[path = "recover_tests.rs"]
mod recover_tests;

/// A scratch name of the form the marker holds, unlike the staging tests' one.
const STAGING: &str = "restore-staging-0123456789abcdef0123456789abcdef";
const MEMBERS: [&str; 7] = [
    "orch.db",
    "orch.db-wal",
    "orch.db-shm",
    "blobs",
    "repos",
    "spool",
    "generation",
];

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;
/// Where each member lies, `<place>/<member>`, and the inode that lies there.
type Lies = BTreeMap<String, u64>;
/// What a directory holds, with the mode of each entry.
type Contents = BTreeMap<PathBuf, (u32, Vec<u8>)>;

fn private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, PermissionsExt::from_mode(0o600)).unwrap();
}

/// What a daemon that did not close its database leaves, and its generation.
fn with_sidecars(fixture: &Fixture) {
    for name in ["orch.db-wal", "orch.db-shm", "generation"] {
        private(
            &fixture.root().join(name),
            format!("replaced {name}").as_bytes(),
        );
    }
}

/// Remove those of `members` that are there.
fn absent(root: &Path, members: &[&str]) {
    for path in members.iter().map(|member| root.join(member)) {
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(path).unwrap(),
            Ok(_) => fs::remove_file(path).unwrap(),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        }
    }
}

/// The members that a database-only restore keeps (R76, R124).
const KEPT: [&str; 2] = ["blobs", "repos"];

/// R138's layout table and its one rule across members, as a test reads them:
/// the commands that will read the table are not built.
fn stated_layout(marker: &Marker, lies: &Lies) -> std::result::Result<(), String> {
    let full = marker.staged[3];
    let (mut moved_in, mut not_out) = (None, None);
    for (index, member) in MEMBERS.into_iter().enumerate() {
        let places: Vec<_> = ["live", "staging", "replaced"]
            .into_iter()
            .filter(|place| lies.contains_key(&format!("{place}/{member}")))
            .collect();
        let (replaced, staged) = (marker.replaced[index], marker.staged[index]);
        let stated = match (replaced, staged) {
            _ if !full && KEPT.contains(&member) => matches!(places[..], [] | ["live"]),
            (true, true) => matches!(
                places[..],
                ["live", "staging"] | ["staging", "replaced"] | ["live", "replaced"]
            ),
            (true, false) => matches!(places[..], ["live"] | ["replaced"]),
            (false, true) => matches!(places[..], ["staging"] | ["live"]),
            (false, false) => places.is_empty(),
        };
        if !stated {
            return Err(format!("{member} lies in {places:?}"));
        }
        if staged && !places.contains(&"staging") {
            moved_in = Some(member);
        }
        if replaced && !places.contains(&"replaced") {
            not_out = Some(member);
        }
    }
    match (moved_in, not_out) {
        (Some(moved), Some(left)) => Err(format!("{moved} is in before {left} is out")),
        _ => Ok(()),
    }
}

/// R138's test of an abandonment that has reached its end.
fn abandonment_ended(marker: &Marker, lies: &Lies) -> bool {
    let full = marker.staged[3];
    MEMBERS.into_iter().enumerate().all(|(index, member)| {
        let at = |place: &str| lies.contains_key(&format!("{place}/{member}"));
        let kept = !full && KEPT.contains(&member);
        !at("replaced") && (kept && !at("staging") || !kept && at("live") == marker.replaced[index])
    })
}

/// The inode and contents of a directory that may be absent.
fn directory(root: &Path, member: &str) -> Option<(u64, Contents)> {
    let metadata = fs::symlink_metadata(root.join(member)).ok()?;
    Some((metadata.ino(), contents(root, member)))
}

struct Swap {
    fixture: Fixture,
    staged: Staged,
}

impl Swap {
    async fn new(database_only: bool, live: fn(&Fixture)) -> Self {
        let fixture = if database_only {
            Fixture::database_only().await
        } else {
            Fixture::new().await
        };
        live(&fixture);
        let staged = fixture
            .run_with(|_| {}, STAGING, &mut |_, _| Ok(()))
            .unwrap();
        Self { fixture, staged }
    }

    fn root(&self) -> PathBuf {
        self.fixture.root()
    }

    fn staging(&self) -> PathBuf {
        self.root().join(&self.staged.directory)
    }

    fn replaced(&self) -> PathBuf {
        self.root().join("backups").join(&self.staged.pre_restore)
    }

    fn run_with(
        &self,
        adjust: impl FnOnce(&mut Preconditions<'_>, &mut Record<'_>),
        gate: Gate<'_>,
    ) -> Result<()> {
        let backup = ConfinedDir::open(&self.fixture.backup).unwrap();
        let mut pre = Preconditions {
            backup: &backup,
            kind: self.fixture.kind,
            schema_version: self.fixture.schema as u32,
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
        let manifest = measure(&self.fixture.backup.join("manifest.json")).1;
        let mut record = Record {
            backup: "synthetic-backup",
            manifest_sha256: &manifest,
            destination_sha256: &"12".repeat(32),
            confirmation: Confirmation::Typed,
        };
        adjust(&mut pre, &mut record);
        swap_at(&self.fixture.data, &pre, &record, &self.staged, gate)
    }

    /// Swap, recording each step and failing the one numbered `failing`.
    fn traced(&self, failing: Option<usize>) -> (Result<()>, Vec<String>) {
        let known: Vec<(u64, &str)> = [
            (self.root(), "root"),
            (self.staging(), "staging"),
            (self.replaced(), "replaced"),
        ]
        .into_iter()
        .map(|(path, name)| (fs::metadata(path).unwrap().ino(), name))
        .collect();
        let mut trace = Vec::new();
        let result = self.run_with(|_, _| {}, &mut |step| {
            trace.push(label(&step, &known));
            if failing == Some(trace.len() - 1) {
                return Err(io::Error::other("synthetic stop"));
            }
            Ok(())
        });
        (result, trace)
    }

    fn lies(&self) -> Lies {
        let mut lies = BTreeMap::new();
        for (place, dir) in [
            ("live", self.root()),
            ("staging", self.staging()),
            ("replaced", self.replaced()),
        ] {
            for member in MEMBERS {
                if let Ok(metadata) = fs::symlink_metadata(dir.join(member)) {
                    lies.insert(format!("{place}/{member}"), metadata.ino());
                }
            }
        }
        lies
    }

    fn marker(&self) -> Marker {
        let path = self.root().join(MARKER);
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o600);
        let bytes = fs::read(path).unwrap();
        assert!(bytes.len() <= MAX_BYTES, "{}", bytes.len());
        Marker::decode(&bytes).unwrap()
    }

    fn temporaries(&self) -> Vec<PathBuf> {
        names(&self.root())
            .into_iter()
            .filter(|name| name.starts_with("restore-in-progress.tmp-"))
            .map(|name| self.root().join(name))
            .collect()
    }

    /// Put back what a stopped swap had done, so that one fixture serves every
    /// stop. The members are renamed back, so each is the same inode as before.
    fn undo(&self, done: &[String], mut after_each: impl FnMut()) {
        for step in done.iter().rev() {
            let (from, to, member) = match step.split_once(' ') {
                Some(("Out", member)) => (self.replaced(), self.root(), member),
                Some(("In", member)) => (self.root(), self.staging(), member),
                _ => continue,
            };
            fs::rename(from.join(member), to.join(member)).unwrap();
            after_each();
        }
        for path in self.temporaries() {
            fs::remove_file(path).unwrap();
        }
        absent(&self.root(), &[MARKER]);
    }
}

fn label(step: &Step<'_>, known: &[(u64, &str)]) -> String {
    match step {
        Step::WriteMarker => "write marker".into(),
        Step::PublishMarker => "publish marker".into(),
        Step::Move(phase, member) => format!("{phase:?} {member}"),
        Step::Sync(fd) => {
            let ino = nix::sys::stat::fstat(fd).unwrap().st_ino;
            let name = known.iter().find(|k| k.0 == ino).map_or("file", |k| k.1);
            format!("sync {name}")
        }
    }
}

fn expected_trace(out: &[&str], into: &[&str]) -> Vec<String> {
    let mut trace: Vec<String> = ["write marker", "sync file", "publish marker", "sync root"]
        .map(String::from)
        .into();
    for member in out {
        trace.extend([
            format!("Out {member}"),
            "sync root".into(),
            "sync replaced".into(),
        ]);
    }
    for member in into {
        trace.extend([
            format!("In {member}"),
            "sync staging".into(),
            "sync root".into(),
        ]);
    }
    trace
}

/// The layout that the moves among `done` leave.
fn after(mut lies: Lies, done: &[String]) -> Lies {
    for step in done {
        let (from, to, member) = match step.split_once(' ') {
            Some(("Out", member)) => ("live", "replaced", member),
            Some(("In", member)) => ("staging", "live", member),
            _ => continue,
        };
        let inode = lies.remove(&format!("{from}/{member}")).unwrap();
        assert!(lies.insert(format!("{to}/{member}"), inode).is_none());
    }
    lies
}

/// The contents of one member below `dir`, a file or a directory.
fn contents(dir: &Path, member: &str) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
    let path = dir.join(member);
    if path.is_dir() {
        tree(&path)
    } else {
        let mode = fs::metadata(&path).unwrap().mode();
        BTreeMap::from([(PathBuf::new(), (mode, fs::read(path).unwrap()))])
    }
}

const STAGED_FULL: [&str; 5] = ["orch.db", "blobs", "repos", "spool", "generation"];
const STAGED_DATABASE: [&str; 3] = ["orch.db", "spool", "generation"];

#[tokio::test]
async fn a_full_restore_is_marked_then_swapped_in_the_stated_order() {
    let swap = Swap::new(false, with_sidecars).await;
    let root = swap.root();
    let before: Vec<_> = MEMBERS.map(|m| contents(&root, m)).into();
    let staged: Vec<_> = STAGED_FULL.map(|m| contents(&swap.staging(), m)).into();
    let lies = swap.lies();
    let mut synced_file = None;
    let mut trace = Vec::new();
    let known: Vec<(u64, &str)> = [
        (root.clone(), "root"),
        (swap.staging(), "staging"),
        (swap.replaced(), "replaced"),
    ]
    .into_iter()
    .map(|(path, name)| (fs::metadata(path).unwrap().ino(), name))
    .collect();
    swap.run_with(|_, _| {}, &mut |step| {
        if let Step::Sync(fd) = &step
            && label(&step, &known) == "sync file"
        {
            synced_file = Some(nix::sys::stat::fstat(fd)?.st_ino);
        }
        trace.push(label(&step, &known));
        Ok(())
    })
    .unwrap();

    assert_eq!(trace, expected_trace(&MEMBERS, &STAGED_FULL));
    assert_eq!(swap.lies(), after(lies, &trace));
    assert!(names(&swap.staging()).is_empty());
    for (member, before) in MEMBERS.iter().zip(before) {
        assert_eq!(contents(&swap.replaced(), member), before, "{member}");
    }
    for (member, staged) in STAGED_FULL.iter().zip(staged) {
        assert_eq!(contents(&root, member), staged, "{member}");
    }
    assert!(!root.join("orch.db-wal").exists() && !root.join("orch.db-shm").exists());

    // The file that was synced is the one that now stands as the marker.
    assert_eq!(
        synced_file,
        Some(fs::metadata(root.join(MARKER)).unwrap().ino())
    );
    assert!(swap.temporaries().is_empty());
    let manifest = measure(&swap.fixture.backup.join("manifest.json")).1;
    assert_eq!(
        swap.marker(),
        Marker {
            format: 1,
            staging: swap.staged.directory.replace("restore-staging-", ""),
            replaced_at: "20260101T000000.000000000Z".into(),
            backup: "synthetic-backup".into(),
            manifest_sha256: manifest,
            destination_sha256: "12".repeat(32),
            lineage: swap.staged.lineage.clone(),
            generation: swap.staged.generation.clone(),
            confirmation: Confirmation::Typed,
            direction: Direction::Forward,
            database_sha256: swap.staged.database_sha256.clone(),
            replaced: [true; 7],
            staged: [true, false, false, true, true, true, true],
        }
    );
    // What the end step will hold the live files to.
    assert_eq!(
        measure(&root.join("orch.db")).1,
        swap.marker().database_sha256
    );
    assert_eq!(
        fs::read_to_string(root.join("generation")).unwrap(),
        swap.marker().generation
    );
}

#[tokio::test]
async fn a_database_only_restore_leaves_the_blobs_and_repositories_where_they_are() {
    let swap = Swap::new(true, with_sidecars).await;
    let root = swap.root();
    let kept = ["blobs", "repos"].map(|m| {
        (
            fs::metadata(root.join(m)).unwrap().ino(),
            contents(&root, m),
        )
    });
    let lies = swap.lies();
    let (result, trace) = swap.traced(None);
    result.unwrap();
    let out = [
        "orch.db",
        "orch.db-wal",
        "orch.db-shm",
        "spool",
        "generation",
    ];
    assert_eq!(trace, expected_trace(&out, &STAGED_DATABASE));
    assert_eq!(swap.lies(), after(lies, &trace));
    for (member, kept) in ["blobs", "repos"].iter().zip(kept) {
        let now = (
            fs::metadata(root.join(member)).unwrap().ino(),
            contents(&root, member),
        );
        assert_eq!(now, kept, "{member}");
    }
    let marker = swap.marker();
    assert_eq!(
        marker.replaced,
        [true, true, true, false, false, true, true]
    );
    assert_eq!(
        marker.staged,
        [true, false, false, false, false, true, true]
    );
}

#[tokio::test]
async fn a_member_that_is_not_at_its_live_name_is_only_moved_in() {
    let swap = Swap::new(false, |_| {}).await;
    let root = swap.root();
    absent(&root, &MEMBERS);
    let lies = swap.lies();
    let (result, trace) = swap.traced(None);
    result.unwrap();
    assert_eq!(trace, expected_trace(&[], &STAGED_FULL));
    assert_eq!(swap.lies(), after(lies, &trace));
    assert!(names(&swap.replaced()).is_empty());
    assert_eq!(swap.marker().replaced, [false; 7]);
}

#[tokio::test]
async fn the_public_entry_point_swaps_and_leaves_the_marker() {
    let prepared = Swap::new(false, |_| {}).await;
    let backup = ConfinedDir::open(&prepared.fixture.backup).unwrap();
    let pre = Preconditions {
        backup: &backup,
        kind: Kind::Full,
        schema_version: prepared.fixture.schema as u32,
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
    swap(&prepared.fixture.data, &pre, &record, &prepared.staged).unwrap();
    assert!(names(&prepared.staging()).is_empty());
    assert_eq!(prepared.marker().confirmation, Confirmation::Yes);
}

/// Refused with the whole data directory as it was: no marker of this attempt,
/// nothing moved and no step taken.
#[track_caller]
fn assert_nothing_changed(swap: &Swap, case: &str, result: impl FnOnce(Gate<'_>) -> Result<()>) {
    let root = swap.root();
    let before = tree(&root);
    let mut steps = 0;
    let outcome = result(&mut |_| {
        steps += 1;
        Ok(())
    });
    assert!(outcome.is_err(), "{case}");
    assert_eq!(steps, 0, "{case}: {outcome:?}");
    assert_eq!(tree(&root), before, "{case}: {outcome:?}");
}

type Wrong = (&'static str, fn(&Swap));

async fn each_is_refused_before_the_marker(changes: &[Wrong]) {
    for (case, change) in changes {
        let swap = Swap::new(false, |_| {}).await;
        change(&swap);
        assert_nothing_changed(&swap, case, |gate| swap.run_with(|_, _| {}, gate));
        assert!(!swap.root().join(MARKER).exists(), "{case}");
    }
}

#[tokio::test]
async fn a_wrong_live_entry_is_refused_before_the_marker() {
    each_is_refused_before_the_marker(&[
        ("a directory as the database", |s| {
            fs::remove_file(s.root().join("orch.db")).unwrap();
            fs::create_dir(s.root().join("orch.db")).unwrap();
        }),
        ("a link as the log", |s| {
            absent(&s.root(), &["orch.db-wal"]);
            symlink("orch.db", s.root().join("orch.db-wal")).unwrap()
        }),
        ("a file as the blobs", |s| {
            fs::remove_dir_all(s.root().join("blobs")).unwrap();
            private(&s.root().join("blobs"), b"synthetic");
        }),
        ("a link as the repositories", |s| {
            fs::remove_dir(s.root().join("repos")).unwrap();
            symlink("spool", s.root().join("repos")).unwrap();
        }),
        ("a generation with a second name", |s| {
            private(&s.root().join("generation"), b"synthetic");
            fs::hard_link(s.root().join("generation"), s.root().join("other")).unwrap();
        }),
    ])
    .await;
}

#[tokio::test]
async fn a_wrong_staged_entry_or_destination_is_refused_before_the_marker() {
    each_is_refused_before_the_marker(&[
        ("a staged log", |s| {
            private(&s.staging().join("orch.db-wal"), b"")
        }),
        ("a staged index of the log", |s| {
            private(&s.staging().join("orch.db-shm"), b"")
        }),
        ("an unknown staged entry", |s| {
            private(&s.staging().join("synthetic"), b"")
        }),
        ("a staged member gone", |s| {
            fs::remove_file(s.staging().join("generation")).unwrap()
        }),
        ("a file as the staged spool", |s| {
            fs::remove_dir(s.staging().join("spool")).unwrap();
            private(&s.staging().join("spool"), b"");
        }),
        ("a link as the staged database", |s| {
            fs::remove_file(s.staging().join("orch.db")).unwrap();
            symlink("../orch.db", s.staging().join("orch.db")).unwrap();
        }),
        ("no staging directory", |s| {
            fs::rename(s.staging(), s.root().join("elsewhere")).unwrap()
        }),
        ("a used directory for the replaced state", |s| {
            private(&s.replaced().join("synthetic"), b"")
        }),
        ("a member already set aside", |s| {
            fs::create_dir(s.replaced().join("blobs")).unwrap()
        }),
        ("no directory for the replaced state", |s| {
            fs::remove_dir(s.replaced()).unwrap()
        }),
        ("a link as the directory for the replaced state", |s| {
            fs::remove_dir(s.replaced()).unwrap();
            symlink("../spool", s.replaced()).unwrap();
        }),
    ])
    .await;
}

#[tokio::test]
async fn inputs_that_no_marker_can_hold_are_refused_before_the_marker() {
    type Change = fn(&mut Preconditions<'_>, &mut Record<'_>);
    let mut swap = Swap::new(false, |_| {}).await;
    let changes: [(&str, Change); 8] = [
        ("task ids unchecked", |p, _| {
            p.task_ids_and_workspaces_checked = false
        }),
        ("processes unchecked", |p, _| {
            p.no_recorded_process_alive = false
        }),
        ("not confirmed", |p, _| p.confirmed = false),
        ("space unchecked", |p, _| p.space_checked = false),
        ("another kind than was staged", |p, _| {
            p.kind = Kind::DatabaseOnly
        }),
        ("a path as the backup's name", |_, r| r.backup = "a/b"),
        ("no backup name", |_, r| r.backup = ""),
        ("no manifest hash", |_, r| r.manifest_sha256 = "synthetic"),
    ];
    for (case, change) in changes {
        assert_nothing_changed(&swap, case, |gate| swap.run_with(change, gate));
    }
    let (directory, pre_restore) = (
        swap.staged.directory.clone(),
        swap.staged.pre_restore.clone(),
    );
    for name in ["spool", "restore-staging-../spool", "restore-staging-"] {
        swap.staged.directory = name.into();
        assert_nothing_changed(&swap, name, |gate| swap.run_with(|_, _| {}, gate));
    }
    swap.staged.directory = directory;
    for name in ["spool", "pre-restore-../../spool"] {
        swap.staged.pre_restore = name.into();
        assert_nothing_changed(&swap, name, |gate| swap.run_with(|_, _| {}, gate));
    }
    // The same inputs, unchanged, are accepted: each refusal had its own cause.
    swap.staged.pre_restore = pre_restore;
    swap.run_with(|_, _| {}, &mut |_| Ok(())).unwrap();
}

#[tokio::test]
async fn a_standing_marker_is_never_replaced_whatever_it_holds() {
    let other = Swap::new(false, |_| {}).await;
    other.traced(None).0.unwrap();
    let valid = fs::read(other.root().join(MARKER)).unwrap();
    for kind in ["valid", "invalid", "empty", "directory", "link"] {
        let swap = Swap::new(false, |_| {}).await;
        let marker = swap.root().join(MARKER);
        match kind {
            "valid" => private(&marker, &valid),
            "invalid" => private(&marker, b"synthetic"),
            "empty" => private(&marker, b""),
            "directory" => fs::create_dir(&marker).unwrap(),
            _ => symlink("synthetic-absent", &marker).unwrap(),
        }
        assert_nothing_changed(&swap, kind, |gate| swap.run_with(|_, _| {}, gate));
    }
}

#[tokio::test]
async fn an_entry_that_appears_at_a_destination_stops_the_swap() {
    // The step at which it appears, the place, the member and whether it is a directory.
    for (at, place, member, directory) in [
        ("Out orch.db-wal", "replaced", "orch.db-wal", false),
        ("Out blobs", "replaced", "blobs", true),
        ("In orch.db", "live", "orch.db", false),
        ("In spool", "live", "spool", true),
    ] {
        let swap = Swap::new(false, with_sidecars).await;
        let lies = swap.lies();
        let target = if place == "live" {
            swap.root()
        } else {
            swap.replaced()
        }
        .join(member);
        let mut trace = Vec::new();
        let mut planted = None;
        let error = swap
            .run_with(|_, _| {}, &mut |step| {
                trace.push(match &step {
                    Step::Move(phase, member) => format!("{phase:?} {member}"),
                    _ => String::new(),
                });
                if trace.last().unwrap() == at {
                    if directory {
                        fs::create_dir(&target)?;
                    } else {
                        private(&target, b"planted");
                    }
                    planted = Some(fs::metadata(&target)?.ino());
                }
                Ok(())
            })
            .unwrap_err();
        assert_eq!(trace.last().unwrap(), at, "{error}");
        let mut expected = after(lies, &trace[..trace.len() - 1]);
        expected.insert(format!("{place}/{member}"), planted.unwrap());
        assert_eq!(swap.lies(), expected, "{at}");
        if !directory {
            assert_eq!(fs::read(&target).unwrap(), b"planted", "{at}");
        }
        swap.marker();
    }
}

/// Stop before each step of a swap in turn, and after the last one. Every
/// layout a marker stands over is one that R138 states, on the way forward and
/// after each rename of the way back, which the test makes itself in R138's
/// order: `--abandon` is not built. `removed` are directories taken away after
/// staging and before the swap.
async fn stopped_at_every_step(database_only: bool, steps: usize, removed: &[&str]) {
    let whole = Swap::new(database_only, with_sidecars).await;
    let (result, full) = whole.traced(None);
    result.unwrap();
    // Each sync has its own entry, so each is stopped at in turn.
    assert_eq!(full.len(), steps);
    let published = full.iter().position(|s| s == "publish marker").unwrap();
    let swap = Swap::new(database_only, with_sidecars).await;
    let root = swap.root();
    absent(&root, removed);
    let lies = swap.lies();
    let kept = KEPT.map(|member| directory(&root, member));
    let assert_kept = |case: &str| {
        if database_only {
            assert_eq!(KEPT.map(|member| directory(&root, member)), kept, "{case}");
        }
    };
    let assert_stated = |marker: &Marker, case: &str| {
        let found = swap.lies();
        stated_layout(marker, &found).unwrap_or_else(|wrong| panic!("{case}: {wrong}"));
        assert_kept(case);
        if database_only {
            for (member, place) in KEPT.iter().flat_map(|m| [(m, "staging"), (m, "replaced")]) {
                let mut misplaced = found.clone();
                misplaced.insert(format!("{place}/{member}"), 0);
                assert!(
                    stated_layout(marker, &misplaced).is_err(),
                    "{case}: {member} in {place}"
                );
            }
        }
    };
    for stop in 0..=full.len() {
        let failing = (stop < full.len()).then_some(stop);
        let (result, trace) = swap.traced(failing);
        match failing {
            Some(_) => {
                let message = result.unwrap_err().to_string();
                assert!(message.contains("synthetic stop"), "{stop}: {message}");
                assert_eq!(trace, full[..=stop], "{stop}");
            }
            None => {
                result.unwrap();
                assert_eq!(trace, full);
            }
        }
        assert_eq!(swap.lies(), after(lies.clone(), &full[..stop]), "{stop}");
        assert_eq!(root.join(MARKER).exists(), stop > published, "{stop}");
        assert_kept(&stop.to_string());
        let marker = (stop > published).then(|| swap.marker());
        if let Some(marker) = &marker {
            assert_stated(marker, &format!("stopped at {stop}"));
        }
        // Written and not yet renamed: R138 has the next command remove it.
        assert_eq!(
            swap.temporaries().len(),
            usize::from(stop > 0 && stop <= published),
            "{stop}"
        );
        let mut back = 0;
        swap.undo(&full[..stop], || {
            back += 1;
            // Only a published marker lets a member move.
            let marker = marker.as_ref().unwrap();
            assert_stated(marker, &format!("stopped at {stop}, {back} back"));
        });
        assert_eq!(swap.lies(), lies, "{stop}");
        if let Some(marker) = &marker {
            assert!(abandonment_ended(marker, &swap.lies()), "{stop}");
        }
    }
}

#[tokio::test]
async fn a_stop_at_any_step_of_a_full_swap_leaves_a_stated_layout_and_moves_nothing_more() {
    stopped_at_every_step(false, 40, &[]).await;
}

#[tokio::test]
async fn a_stop_at_any_step_of_a_database_only_swap_leaves_a_stated_layout() {
    stopped_at_every_step(true, 28, &[]).await;
}

#[tokio::test]
async fn stopped_guard_refuses_real_marked_swaps_without_changing_the_layout() {
    use super::super::layout::{Classification, Observed, RecoveryRead, classify};

    for (database_only, stop) in [
        (false, 5),
        (false, 14),
        (false, 17),
        (false, 20),
        (false, 35),
        (true, 14),
    ] {
        let swap = Swap::new(database_only, with_sidecars).await;
        let root = swap.root();
        let staging = swap.staging();
        let replaced = swap.replaced();
        let (result, trace) = swap.traced(Some(stop));
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains("synthetic stop"),
            "stop {stop}, database only {database_only}: {error}"
        );
        assert_eq!(trace.len(), stop + 1);
        let marker = swap.marker();
        let Swap { fixture, .. } = swap;
        let Fixture {
            temp: _temp, data, ..
        } = fixture;
        // Hold the fixture directory alive while releasing its daemon lock.
        drop(data);
        let before = snapshot(&root);

        for database in [Database::Required, Database::Optional] {
            let guard = StoppedGuard::acquire(&root).unwrap();
            let holder = Holder {
                kind: LockKind::Vacuum,
                pid: 42,
                started_at: "2026-01-01T00:00:00Z".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            };
            let error = guard.admit(&holder, database).unwrap_err();
            assert!(
                matches!(error, DataDirError::UnfinishedRestore),
                "stop {stop}, database only {database_only}, {database:?}: {error}"
            );
            assert_eq!(
                snapshot(&root),
                before,
                "stop {stop}, database only {database_only}, {database:?}"
            );
        }

        let list = |path: &Path| ConfinedDir::open(path).unwrap().list().unwrap();
        let live = list(&root);
        let staging = list(&staging);
        let pre_restore = list(&replaced);
        let observed = Observed {
            live: &live,
            staging: Some(&staging),
            pre_restore: Some(&pre_restore),
        };
        let classified = classify(&marker, RecoveryRead::Forward, observed);
        assert!(
            matches!(classified, Ok(Classification::Ordinary(_))),
            "stop {stop}, database only {database_only}: {classified:?}"
        );
    }
}

#[tokio::test]
async fn a_database_only_swap_without_blobs_leaves_stated_layouts() {
    stopped_at_every_step(true, 28, &["blobs"]).await;
}

#[tokio::test]
async fn a_database_only_swap_without_repositories_leaves_stated_layouts() {
    stopped_at_every_step(true, 28, &["repos"]).await;
}

#[tokio::test]
async fn a_database_only_swap_without_either_directory_leaves_stated_layouts() {
    stopped_at_every_step(true, 28, &KEPT).await;
}

#[tokio::test]
async fn a_database_only_swap_refuses_a_kept_directory_in_staging_or_pre_restore() {
    let swap = Swap::new(true, with_sidecars).await;
    for member in KEPT {
        for (place, dir) in [
            ("staging", swap.staging()),
            ("pre-restore", swap.replaced()),
        ] {
            let live = swap.root().join(member);
            let misplaced = dir.join(member);
            let refused = |case: &str| {
                let case = format!("{member} {case} {place}");
                assert_nothing_changed(&swap, &case, |gate| swap.run_with(|_, _| {}, gate));
                assert!(!swap.root().join(MARKER).exists(), "{case}");
            };
            fs::create_dir(&misplaced).unwrap();
            refused("also in");
            fs::remove_dir(&misplaced).unwrap();
            fs::rename(&live, &misplaced).unwrap();
            refused("moved to");
            fs::rename(&misplaced, &live).unwrap();
        }
    }
    // Each refusal had its own cause.
    swap.run_with(|_, _| {}, &mut |_| Ok(())).unwrap();
}

/// The marker's bits tell the kind of restore only because a full restore
/// stages both directories when they hold nothing.
#[tokio::test]
async fn a_full_restore_stages_and_marks_both_directories_even_when_empty() {
    let mut fixture = Fixture::new().await;
    let data = Arc::new(acquire(&fixture.temp.path().join("without-blobs")));
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    storage.close().await.unwrap();
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .unwrap();
    let copy = backup::copy(
        &data,
        &DeletionExclusion::default(),
        "p",
        "synthetic-generation1",
    )
    .unwrap();
    fixture.backup = data
        .database_path()
        .with_file_name("backups")
        .join(&copy.directory);
    fixture.files = copy
        .files
        .into_iter()
        .map(|file| (file.name, file.size, file.sha256))
        .collect();
    let named: Vec<_> = fixture.files.iter().map(|file| file.0.as_str()).collect();
    assert_eq!(named, ["orch.db"]);
    fixture.write_manifest("full");
    let staged = fixture
        .run_with(|_| {}, STAGING, &mut |_, _| Ok(()))
        .unwrap();
    let swap = Swap { fixture, staged };
    assert_eq!(names(&swap.staging().join("blobs")), ["sha256"]);
    assert!(names(&swap.staging().join("blobs/sha256")).is_empty());
    assert!(names(&swap.staging().join("repos")).is_empty());

    // Neither can be left out of a full restore's marker.
    for member in KEPT {
        let (staged, aside) = (swap.staging().join(member), swap.root().join("aside"));
        fs::rename(&staged, &aside).unwrap();
        assert_nothing_changed(&swap, member, |gate| swap.run_with(|_, _| {}, gate));
        fs::rename(&aside, &staged).unwrap();
    }
    swap.run_with(|_, _| {}, &mut |_| Ok(())).unwrap();
    let marker = swap.marker();
    assert_eq!([marker.staged[3], marker.staged[4]], [true, true]);
}

/// Read a run of project `p` as a pooled read does. The storage port folds the
/// cause of a failed read into one backend error, so this stops below it.
fn read_run(data: &DataDir) -> Result<Option<orch_core::store::Record>> {
    let mut conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let tx = conn.transaction().unwrap();
    let blobs = DiskBlobStore::open(data.root()).unwrap();
    let caller = caller("p");
    EntityRead::reader(&tx, &caller, &blobs, FailureState::new()).get(Family::Run, "run_test1")
}

/// What R138 says of a kept directory that somebody removes: the layout table
/// accepts it, the lock makes it again, and only what needs an object notices.
#[tokio::test]
async fn a_removed_directory_is_made_again_empty_and_noticed_by_what_needs_an_object() {
    let Fixture {
        temp: _temp, data, ..
    } = Fixture::new().await;
    let root = data.database_path().parent().unwrap().to_owned();
    // Both pass while the objects are there, so a failure below is the removal's.
    let read = read_run(&data);
    assert!(matches!(read, Ok(Some(_))), "{read:?}");
    backup::copy(
        &data,
        &DeletionExclusion::default(),
        "p",
        "synthetic-generation2",
    )
    .unwrap();
    drop(data);
    for member in KEPT {
        fs::remove_dir_all(root.join(member)).unwrap();
    }
    let data = Arc::new(acquire(&root));
    assert_eq!(names(&root.join("blobs")), ["sha256", "tmp"]);
    assert!(names(&root.join("blobs/sha256")).is_empty());
    assert!(names(&root.join("repos")).is_empty());

    // Opening the storage reads no object, so it does not notice.
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    storage.close().await.unwrap();
    let read = read_run(&data);
    assert!(
        matches!(
            read,
            Err(SqliteError::EntityCorrupt {
                family: "run",
                check: "prompt object",
                ..
            })
        ),
        "{read:?}"
    );
    let copied = backup::copy(
        &data,
        &DeletionExclusion::default(),
        "p",
        "synthetic-generation3",
    );
    assert!(
        matches!(
            &copied,
            Err(SqliteError::Confined(ConfinedError::Io(error)))
                if error.kind() == io::ErrorKind::NotFound
        ),
        "{copied:?}"
    );
}
