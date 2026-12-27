//! Every case makes its own invented project below a new temporary directory.
use super::*;
use crate::data_dir::confined::{PUBLICATION_FAULT, PublicationPhase};
use crate::data_dir::{DataDir, LockKind};
use nix::fcntl::Flock;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, Permissions};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

fn holder() -> Holder {
    Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn private(path: &Path) {
    fs::create_dir(path).unwrap();
    mode(path, 0o700);
}

fn mode(path: &Path, bits: u32) {
    fs::set_permissions(path, Permissions::from_mode(bits)).unwrap();
}

fn init(
    project: &Path,
    home: &Path,
    data_dir: Option<&Path>,
    agent_context: bool,
    step: &mut dyn FnMut(Step<'_>) -> io::Result<()>,
) -> Result<Initialized, InitError> {
    initialize(
        &InitRequest {
            project_dir: project,
            data_home: home,
            data_dir,
            agent_context,
            holder: &holder(),
        },
        synthetic_scan,
        step,
    )
}

// The client tests exercise the signed scanner. This fixture only proves
// that init passes the pinned descriptor and handles its decision each time.
fn synthetic_scan(state: BorrowedFd<'_>, path: &Path) -> Result<bool, String> {
    assert_eq!(path.file_name().unwrap(), STATE);
    let state = nix::sys::stat::fstat(state).unwrap();
    assert_eq!(state.st_ino, fs::metadata(path).unwrap().ino());
    match fs::read(path.join("synthetic-decision")) {
        Ok(decision) if decision == b"legacy" => Ok(true),
        Ok(_) => Err("synthetic legacy ambiguity".into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    project: PathBuf,
    home: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let project = root.join("invented");
        private(&project);
        let home = root.join("home");
        Self {
            _temp: temp,
            root,
            project,
            home,
        }
    }
    fn run(&self) -> Result<Initialized, InitError> {
        init(&self.project, &self.home, None, false, &mut |_| Ok(()))
    }
    fn over(&self, data_dir: &Path) -> Result<Initialized, InitError> {
        init(
            &self.project,
            &self.home,
            Some(data_dir),
            false,
            &mut |_| Ok(()),
        )
    }
    fn hooked(
        &self,
        step: &mut dyn FnMut(Step<'_>) -> io::Result<()>,
    ) -> Result<Initialized, InitError> {
        init(&self.project, &self.home, None, false, step)
    }
    fn id(&self) -> String {
        default_name_from_canonical(&self.project)
    }
    fn data(&self) -> PathBuf {
        self.home.join(self.id())
    }
    fn record(&self) -> PathBuf {
        let name = format!("{:x}", Sha256::digest(self.id().as_bytes()));
        self.home.join("projects").join(name)
    }
    fn pointer(&self) -> PathBuf {
        self.project.join(".orch-project")
    }
    fn published(&self) -> bool {
        self.pointer().symlink_metadata().is_ok()
    }
}

/// Every entry below `root`: its mode, inode, modification/change times and bytes or link target.
type Snapshot = BTreeMap<PathBuf, (u32, u64, (i64, i64), (i64, i64), Vec<u8>)>;
fn snapshot(root: &Path) -> Snapshot {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        let bytes = if meta.is_symlink() {
            fs::read_link(&path).unwrap().into_os_string().into_vec()
        } else if meta.is_file() {
            // A case may plant an entry that denies reading.
            fs::read(&path).unwrap_or_default()
        } else {
            if let Ok(listing) = fs::read_dir(&path) {
                pending.extend(listing.map(|entry| entry.unwrap().path()));
            }
            Vec::new()
        };
        entries.insert(
            path,
            (
                meta.mode(),
                meta.ino(),
                (meta.mtime(), meta.mtime_nsec()),
                (meta.ctime(), meta.ctime_nsec()),
                bytes,
            ),
        );
    }
    entries
}

/// Refused, with the reason named, and nothing below the fixture changed.
fn refused_unchanged(
    fixture: &Fixture,
    reason: &str,
    run: impl FnOnce() -> Result<Initialized, InitError>,
) {
    let before = snapshot(&fixture.root);
    let error = run().unwrap_err().to_string();
    assert!(error.contains(reason), "{error:?} does not name {reason:?}");
    assert_unchanged(&fixture.root, &before, reason);
}

/// Names what differs: a whole snapshot holds every byte of a database.
fn assert_unchanged(root: &Path, before: &Snapshot, case: &str) {
    let after = snapshot(root);
    let changed: std::collections::BTreeSet<_> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .collect();
    assert!(changed.is_empty(), "{case}: changed {changed:?}");
}

fn count(data: &Path, sql: &str) -> i64 {
    rusqlite::Connection::open(data.join("orch.db"))
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

/// One project row, one default template and one policy row.
fn assert_seeded_once(data: &Path) {
    for table in ["projects", "templates", "project_config"] {
        assert_eq!(
            count(data, &format!("SELECT count(*) FROM {table}")),
            1,
            "{table}"
        );
    }
}

fn contended(data: &Path) -> bool {
    Flock::lock(
        fs::File::open(data.join("orch.lock")).unwrap(),
        FlockArg::LockExclusiveNonblock,
    )
    .is_err()
}

fn stop(at: &'static str) -> impl FnMut(Step<'_>) -> io::Result<()> {
    move |step| {
        if format!("{step:?}") == at {
            Err(io::Error::other("synthetic stop"))
        } else {
            Ok(())
        }
    }
}

#[test]
fn a_new_project_is_owned_seeded_and_published() {
    let fixture = Fixture::new();
    let done = fixture.run().unwrap();
    assert_eq!(
        done,
        Initialized {
            project_id: fixture.id(),
            data_dir: fixture.data(),
            created: true,
            preapproval: true,
        }
    );
    assert_seeded_once(&fixture.data());
    assert_eq!(
        fs::read_to_string(fixture.record()).unwrap(),
        format!("{}\n", fixture.data().display())
    );
    assert_eq!(
        fs::read_to_string(fixture.pointer()).unwrap(),
        format!("{}\n", fixture.id())
    );
    for (path, bits) in [
        (fixture.home.clone(), 0o700),
        (fixture.home.join("projects"), 0o700),
        (fixture.record(), 0o600),
        (fixture.data(), 0o700),
        (fixture.data().join("orch.db"), 0o600),
        (fixture.project.join(".orchestry"), 0o700),
        (fixture.pointer(), 0o644),
    ] {
        let meta = fs::metadata(&path).unwrap();
        assert_eq!(meta.mode() & 0o777, bits, "{}", path.display());
    }
    assert!(!contended(&fixture.data()), "the lock is released");
}

#[test]
fn the_record_precedes_the_pointer_and_the_lock_is_held_throughout() {
    let fixture = Fixture::new();
    let mut seen = Vec::new();
    fixture
        .hooked(&mut |step| {
            if matches!(step, Step::Barrier(_)) {
                return Ok(());
            }
            let name = format!("{step:?}");
            if !matches!(step, Step::Destination | Step::Holder) {
                assert!(contended(&fixture.data()), "{name}");
            }
            let record = fixture.record().exists();
            match step {
                Step::Destination | Step::Holder | Step::Layout | Step::Seed => {
                    assert!(!record && !fixture.published(), "{name}");
                }
                Step::StateDir | Step::Record => {
                    assert_seeded_once(&fixture.data());
                    assert!(!record && !fixture.published(), "{name}");
                }
                Step::Pointer => assert!(record && !fixture.published()),
                Step::Done => assert!(record && fixture.published()),
                Step::Barrier(_) => {}
            }
            seen.push(name);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        seen,
        [
            "Destination",
            "Holder",
            "Layout",
            "Seed",
            "StateDir",
            "Record",
            "Pointer",
            "Done"
        ]
    );
}

#[test]
fn a_stop_at_every_creation_boundary_preserves_the_destination() {
    for at in [
        "Destination",
        "Holder",
        "Layout",
        "Seed",
        "StateDir",
        "Record",
        "Pointer",
        "Done",
    ] {
        let fixture = Fixture::new();
        let error = fixture.hooked(&mut stop(at)).unwrap_err();
        assert!(
            error.to_string().contains("synthetic stop"),
            "{at}: {error}"
        );
        assert_eq!(fixture.published(), at == "Done", "{at}");
        match at {
            "Destination" | "Holder" => {
                assert!(!fixture.data().exists(), "{at}");
                assert!(fixture.run().unwrap().created, "{at}");
            }
            "Done" => {
                let before = snapshot(&fixture.root);
                assert!(!fixture.run().unwrap().created);
                assert_unchanged(&fixture.root, &before, at);
            }
            _ => refused_unchanged(&fixture, "choose another folder", || fixture.run()),
        }
    }
}

#[test]
fn a_retry_keeps_the_policy_and_seeds_nothing() {
    for agent_first in [true, false] {
        let fixture = Fixture::new();
        let first = init(
            &fixture.project,
            &fixture.home,
            None,
            agent_first,
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(first.preapproval, !agent_first);
        let before = snapshot(&fixture.root);
        let again = init(
            &fixture.project,
            &fixture.home,
            None,
            !agent_first,
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(
            (again.created, again.preapproval),
            (false, !agent_first),
            "the stored policy stands"
        );
        assert_unchanged(&fixture.root, &before, "complete repeat");
    }

    // What the owner changed or removed afterwards is not put back.
    let fixture = Fixture::new();
    fixture.run().unwrap();
    let connection = rusqlite::Connection::open(fixture.data().join("orch.db")).unwrap();
    connection
        .execute_batch("DELETE FROM templates; DELETE FROM project_config;")
        .unwrap();
    drop(connection);
    let again = fixture.run().unwrap();
    assert_eq!((again.created, again.preapproval), (false, false));
    assert_eq!(count(&fixture.data(), "SELECT count(*) FROM templates"), 0);
}

#[test]
fn a_failed_fresh_barrier_is_neither_repaired_nor_repeated() {
    let control = Fixture::new();
    let mut seen = Vec::new();
    control
        .hooked(&mut |step| {
            if let Step::Barrier(path) = step {
                seen.push(path.to_path_buf());
            }
            Ok(())
        })
        .unwrap();
    for expected in [
        control.data().join("orch.db"),
        control.data(),
        control.home.clone(),
        control.home.join("projects"),
        control.root.clone(),
        control.project.join(".orchestry"),
        control.project.clone(),
    ] {
        assert!(seen.contains(&expected), "{}", expected.display());
    }
    for index in 0..seen.len() {
        let fixture = Fixture::new();
        let mut sequence = 0;
        let result = fixture.hooked(&mut |step| {
            if matches!(step, Step::Barrier(_)) {
                if sequence == index {
                    return Err(io::Error::other("synthetic barrier failure"));
                }
                sequence += 1;
            }
            Ok(())
        });
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("synthetic barrier failure")
        );
        assert!(!fixture.published());
        refused_unchanged(&fixture, "choose another folder", || fixture.run());
    }
}

#[test]
fn publication_faults_leave_incomplete_creations_unchanged() {
    for at in ["Record", "Pointer"] {
        for phase in [
            PublicationPhase::Write,
            PublicationPhase::BeforeLink,
            PublicationPhase::AfterLink,
            PublicationPhase::DirectorySync,
        ] {
            let fixture = Fixture::new();
            let error = fixture
                .hooked(&mut |step| {
                    if format!("{step:?}") == at {
                        PUBLICATION_FAULT.set(Some((phase, false)));
                    }
                    Ok(())
                })
                .unwrap_err()
                .to_string();
            assert!(error.contains("injected publication"), "{at}: {error}");
            if fixture.published() {
                assert_eq!(at, "Pointer");
                let before = snapshot(&fixture.root);
                let repeat = fixture
                    .hooked(&mut |step| {
                        assert!(matches!(step, Step::Destination | Step::Holder), "{step:?}");
                        Ok(())
                    })
                    .unwrap();
                assert!(!repeat.created);
                assert_unchanged(&fixture.root, &before, "both publications are visible");
            } else {
                refused_unchanged(&fixture, "choose another folder", || fixture.run());
            }
        }
    }
}

#[test]
fn data_locations_that_are_not_disjoint_from_the_project_are_refused() {
    let fixture = Fixture::new();
    let inside = fixture.project.join(".orchestry/absent/tail");
    let alias = fixture.root.join("alias");
    symlink(&fixture.project, &alias).unwrap();
    let dangling = fixture.root.join("dangling");
    symlink(fixture.root.join("nowhere"), &dangling).unwrap();
    let external = fixture.root.join("external");
    let none = |_: Step<'_>| Ok(());
    for home in [
        inside.clone(),
        fixture.project.clone(),
        alias.join("home"),
        fixture.root.clone(),
    ] {
        refused_unchanged(&fixture, "disjoint", || {
            init(&fixture.project, &home, None, false, &mut { none })
        });
        refused_unchanged(&fixture, "disjoint", || {
            init(&fixture.project, &home, Some(&external), false, &mut {
                none
            })
        });
    }
    for data in [
        inside.clone(),
        fixture.project.clone(),
        alias.join("missing"),
        fixture.root.clone(),
    ] {
        refused_unchanged(&fixture, "disjoint", || fixture.over(&data));
    }
    for data in [fixture.home.clone(), fixture.home.join("projects/x")] {
        refused_unchanged(&fixture, "record directory", || fixture.over(&data));
    }
    refused_unchanged(&fixture, "absolute", || fixture.over(Path::new("relative")));
    refused_unchanged(&fixture, "absolute", || {
        fixture.over(&fixture.root.join("x/../y"))
    });
    refused_unchanged(&fixture, "symbolic link", || fixture.over(&alias));
    assert!(fixture.over(&dangling.join("data")).is_err());

    // A recorded destination inside the project is judged the same way.
    private(&fixture.home);
    private(&fixture.home.join("projects"));
    fs::write(fixture.record(), format!("{}\n", inside.display())).unwrap();
    refused_unchanged(&fixture, "disjoint", || fixture.run());
    fs::remove_file(fixture.record()).unwrap();

    // The control: an external destination, and one reached through a link
    // above it, which is recorded as what it resolves to.
    let real = fixture.root.join("real");
    private(&real);
    let via = fixture.root.join("via");
    symlink(&real, &via).unwrap();
    let done = fixture.over(&via.join("data")).unwrap();
    assert_eq!(done.data_dir, real.join("data"));
}

#[test]
fn a_replaced_directory_or_lock_is_never_published_through() {
    #[derive(Debug)]
    enum Swap {
        Home,
        Records,
        Data,
        Lock,
        Project,
    }
    for at in ["Record", "Pointer"] {
        for swap in [
            Swap::Home,
            Swap::Records,
            Swap::Data,
            Swap::Lock,
            Swap::Project,
        ] {
            let fixture = Fixture::new();
            // Outside the home, so that replacing one leaves the other.
            let data = fixture.root.join("data");
            let aside = fixture.root.join("aside");
            let target = match swap {
                Swap::Home => fixture.home.clone(),
                Swap::Records => fixture.home.join("projects"),
                Swap::Data => data.clone(),
                Swap::Lock => data.join("orch.lock"),
                Swap::Project => fixture.project.clone(),
            };
            let mut after = None;
            let result = init(
                &fixture.project,
                &fixture.home,
                Some(&data),
                false,
                &mut |step| {
                    if format!("{step:?}") == at {
                        fs::rename(&target, &aside)?;
                        if matches!(swap, Swap::Lock) {
                            fs::write(&target, b"substitute")?;
                            mode(&target, 0o600);
                        } else {
                            private(&target);
                        }
                        after = Some(snapshot(&fixture.root));
                    }
                    Ok(())
                },
            );
            let case = format!("{swap:?} at {at}");
            let error = result.unwrap_err().to_string();
            assert!(error.contains("changed during init"), "{case}: {error}");
            assert_eq!(Some(snapshot(&fixture.root)), after, "{case}");
            assert!(!fixture.published(), "{case}");
        }
    }
}

#[test]
fn an_entry_planted_before_publication_is_refused_and_preserved() {
    for at in ["Record", "Pointer"] {
        let fixture = Fixture::new();
        let elsewhere = fixture.root.join("elsewhere");
        private(&elsewhere);
        let mut after = None;
        let result = fixture.hooked(&mut |step| {
            if format!("{step:?}") == at {
                if at == "Record" {
                    fs::write(fixture.record(), format!("{}\n", elsewhere.display()))?;
                } else {
                    fs::write(fixture.pointer(), b"another-project\n")?;
                }
                after = Some(snapshot(&fixture.root));
            }
            Ok(())
        });
        assert!(result.is_err(), "{at}");
        assert_eq!(Some(snapshot(&fixture.root)), after, "{at}");
    }
}

#[test]
fn init_obeys_the_required_discovery_callback_before_writes() {
    for (decision, expected) in [
        (b"legacy".as_slice(), "orch import --dry-run"),
        (b"ambiguous".as_slice(), "synthetic legacy ambiguity"),
    ] {
        let fixture = Fixture::new();
        let state = fixture.project.join(STATE);
        private(&state);
        fs::write(state.join("synthetic-decision"), decision).unwrap();
        refused_unchanged(&fixture, expected, || fixture.run());
    }

    let fixture = Fixture::new();
    let state = fixture.project.join(STATE);
    private(&state);
    let mut after = None;
    let result = fixture.hooked(&mut |step| {
        if matches!(step, Step::Holder) {
            fs::write(state.join("synthetic-decision"), b"legacy")?;
            after = Some(snapshot(&fixture.root));
        }
        Ok(())
    });
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("orch import --dry-run")
    );
    assert_unchanged(&fixture.root, &after.unwrap(), "late legacy state");
}

/// A destination that holds the lock of an earlier holder and nothing else.
fn leftover(path: &Path) {
    private(path);
    fs::write(path.join("orch.lock"), b"an earlier holder").unwrap();
    mode(&path.join("orch.lock"), 0o600);
}

fn private_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    mode(path, 0o600);
}

#[test]
fn even_a_lock_or_empty_layout_is_nonempty() {
    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    leftover(&data);
    refused_unchanged(&fixture, "choose another folder", || fixture.over(&data));

    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    drop(DataDir::acquire(&data, &holder()).unwrap());
    refused_unchanged(&fixture, "choose another folder", || fixture.over(&data));
}

#[test]
fn an_empty_existing_destination_is_fresh() {
    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    private(&data);
    assert!(fixture.over(&data).unwrap().created);
    assert_seeded_once(&data);
}

#[test]
fn late_foreign_state_refuses_before_the_next_write() {
    for at in ["Holder", "Layout"] {
        let fixture = Fixture::new();
        let destination = fixture.root.join("outside");
        private(&destination);
        let mut after = None;
        let result = init(
            &fixture.project,
            &fixture.home,
            Some(&destination),
            false,
            &mut |step| {
                if format!("{step:?}") == at {
                    private_file(&destination.join("foreign"), b"invented");
                    after = Some(snapshot(&fixture.root));
                }
                Ok(())
            },
        );
        assert!(result.unwrap_err().to_string().contains("unrelated files"));
        assert_unchanged(&fixture.root, &after.unwrap(), at);
    }
}

#[test]
fn either_missing_publication_refuses_a_seed_unchanged() {
    for remove_pointer in [false, true] {
        let fixture = Fixture::new();
        fixture.run().unwrap();
        fs::remove_file(if remove_pointer {
            fixture.pointer()
        } else {
            fixture.record()
        })
        .unwrap();
        refused_unchanged(
            &fixture,
            "pointer and project record are incomplete",
            || fixture.run(),
        );
    }
}

#[test]
fn altered_seed_and_foreign_files_do_not_allow_takeover() {
    for sql in [
        "UPDATE templates SET body='invented' WHERE name='default'",
        "DELETE FROM templates WHERE name='default'",
    ] {
        let fixture = Fixture::new();
        fixture.hooked(&mut stop("Record")).unwrap_err();
        let data = fixture.data();
        rusqlite::Connection::open(data.join("orch.db"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
        refused_unchanged(
            &fixture,
            "pointer and project record are incomplete",
            || fixture.run(),
        );
        private_file(&data.join("blobs/sha256/kept"), b"invented");
        refused_unchanged(
            &fixture,
            "pointer and project record are incomplete",
            || fixture.run(),
        );
    }
}

#[test]
fn incomplete_folder_guidance_escapes_the_path() {
    let fixture = Fixture::new();
    let data = fixture.root.join("line\u{1b}with\tescapes");
    leftover(&data);
    let error = fixture.over(&data).unwrap_err().to_string();
    assert!(error.contains(&format!("{data:?}")), "{error}");
    assert!(!error.contains(['\u{1b}', '\t']), "{error}");
    assert!(error.contains("only if you started this creation and know it is safe"));
}

#[test]
fn a_matching_retry_validates_the_state_directory_before_any_write() {
    let fixture = Fixture::new();
    fixture.run().unwrap();
    private_file(&fixture.data().join("orch.lock"), b"an earlier holder");
    let state = fixture.project.join(".orchestry");
    fs::remove_dir(&state).unwrap();
    fs::write(&state, b"invented").unwrap();
    refused_unchanged(&fixture, "expected directory", || fixture.run());
    fs::remove_file(&state).unwrap();
    let outside = fixture.root.join("outside");
    private(&outside);
    symlink(&outside, &state).unwrap();
    refused_unchanged(&fixture, "symbolic link", || fixture.run());
}

/// A published project with its data directory outside the data home, so that
/// a case can change one without the other.
fn published_apart(fixture: &Fixture) -> PathBuf {
    let data = fixture.root.join("data");
    fixture.over(&data).unwrap();
    private_file(&data.join("orch.lock"), b"an earlier holder");
    data
}

#[derive(Debug, Clone, Copy)]
enum RecordChange {
    Home,
    Records,
    Gone,
    Replaced,
}

fn change_record(fixture: &Fixture, change: RecordChange) -> io::Result<()> {
    let aside = fixture.root.join("aside");
    match change {
        RecordChange::Home => {
            fs::rename(&fixture.home, &aside)?;
            private(&fixture.home);
        }
        RecordChange::Records => {
            fs::rename(fixture.home.join("projects"), &aside)?;
            private(&fixture.home.join("projects"));
        }
        RecordChange::Gone => fs::remove_file(fixture.record())?,
        // The same bytes under the same name, in a file that was never synced.
        RecordChange::Replaced => {
            let bytes = fs::read(fixture.record())?;
            fs::rename(fixture.record(), &aside)?;
            private_file(&fixture.record(), &bytes);
        }
    }
    Ok(())
}

#[test]
fn a_record_that_changes_after_its_first_read_is_refused_before_any_write() {
    for at in ["Destination", "Holder"] {
        for change in [
            RecordChange::Home,
            RecordChange::Records,
            RecordChange::Gone,
            RecordChange::Replaced,
        ] {
            let fixture = Fixture::new();
            let data = published_apart(&fixture);
            let mut after = None;
            let result = init(
                &fixture.project,
                &fixture.home,
                Some(&data),
                false,
                &mut |step| {
                    if format!("{step:?}") == at {
                        change_record(&fixture, change)?;
                        after = Some(snapshot(&fixture.root));
                    }
                    Ok(())
                },
            );
            let case = format!("{change:?} at {at}");
            let error = result.expect_err(&case).to_string();
            assert!(error.contains("changed during init"), "{case}: {error}");
            assert_unchanged(&fixture.root, &after.expect(&case), &case);
        }
    }

    // One that appears where there was none at admission.
    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    let mut after = None;
    let result = init(
        &fixture.project,
        &fixture.home,
        Some(&data),
        false,
        &mut |step| {
            if format!("{step:?}") == "Destination" {
                private(&fixture.home);
                private(&fixture.home.join("projects"));
                private_file(&fixture.record(), b"/synthetic/other\n");
                after = Some(snapshot(&fixture.root));
            }
            Ok(())
        },
    );
    assert!(result.is_err());
    assert_unchanged(&fixture.root, &after.unwrap(), "a planted record");
}

#[test]
fn late_pointer_changes_refuse_before_any_write() {
    for at in ["Destination", "Holder"] {
        for complete in [false, true] {
            let fixture = Fixture::new();
            if complete {
                fixture.run().unwrap();
            }
            let mut after = None;
            let result = fixture.hooked(&mut |step| {
                if format!("{step:?}") == at {
                    if complete {
                        fs::rename(fixture.pointer(), fixture.root.join("original"))?;
                        // Replacing a pointer with identical bytes must still be detected.
                        fs::write(fixture.pointer(), format!("{}\n", fixture.id()))?;
                    } else {
                        fs::write(fixture.pointer(), b"another-project\n")?;
                    }
                    after = Some(snapshot(&fixture.root));
                }
                Ok(())
            });
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("changed during init")
            );
            assert_unchanged(&fixture.root, &after.unwrap(), at);
        }
    }
}

#[test]
fn late_home_privacy_refuses_before_any_write() {
    for at in ["Destination", "Holder"] {
        for existing in [false, true] {
            let fixture = Fixture::new();
            let destination = fixture.root.join("outside");
            private(&destination);
            if existing {
                private(&fixture.home);
            }
            let mut after = None;
            let result = init(
                &fixture.project,
                &fixture.home,
                Some(&destination),
                false,
                &mut |step| {
                    if format!("{step:?}") == at {
                        if !existing {
                            private(&fixture.home);
                        }
                        mode(&fixture.home, 0o755);
                        after = Some(snapshot(&fixture.root));
                    }
                    Ok(())
                },
            );
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("no group or other access")
            );
            assert_unchanged(&fixture.root, &after.unwrap(), at);
        }
    }
}

#[test]
fn a_record_lost_or_replaced_before_the_pointer_stops_publication() {
    for change in [
        RecordChange::Home,
        RecordChange::Records,
        RecordChange::Gone,
        RecordChange::Replaced,
    ] {
        let fixture = Fixture::new();
        let data = fixture.root.join("data");
        let result = init(
            &fixture.project,
            &fixture.home,
            Some(&data),
            false,
            &mut |step| {
                if format!("{step:?}") == "Pointer" {
                    change_record(&fixture, change)?;
                }
                Ok(())
            },
        );
        let error = result.expect_err(&format!("{change:?}")).to_string();
        assert!(error.contains("changed during init"), "{change:?}: {error}");
        assert!(!fixture.published(), "{change:?}");
    }
}

#[test]
fn a_destination_moved_into_the_project_after_verification_is_refused() {
    let fixture = Fixture::new();
    let outer = fixture.root.join("outer");
    private(&outer);
    let data = outer.join("data");
    private(&data);
    let mut after = None;
    let result = init(
        &fixture.project,
        &fixture.home,
        Some(&data),
        false,
        &mut |step| {
            if format!("{step:?}") == "Holder" {
                // Every name still leads to the same inode, through the link.
                let moved = fixture.project.join("moved");
                fs::rename(&outer, &moved)?;
                symlink(&moved, &outer)?;
                after = Some(snapshot(&fixture.root));
            }
            Ok(())
        },
    );
    let error = result.unwrap_err().to_string();
    assert!(error.contains("disjoint"), "{error}");
    assert_unchanged(&fixture.root, &after.unwrap(), "moved destination");
}

#[test]
fn a_holder_record_that_cannot_be_written_refuses_before_any_write() {
    let fixture = Fixture::new();
    let long = Holder {
        executable: "x".repeat(4096),
        ..holder()
    };
    refused_unchanged(&fixture, "holder record", || {
        initialize(
            &InitRequest {
                project_dir: &fixture.project,
                data_home: &fixture.home,
                data_dir: None,
                agent_context: false,
                holder: &long,
            },
            synthetic_scan,
            &mut |_| Ok(()),
        )
    });
}

#[test]
fn a_state_directory_that_is_not_a_directory_is_refused() {
    let fixture = Fixture::new();
    let outside = fixture.root.join("outside");
    private(&outside);
    symlink(&outside, fixture.project.join(".orchestry")).unwrap();
    refused_unchanged(&fixture, "symbolic link", || fixture.run());
}

#[test]
fn a_pointer_that_is_not_this_projects_is_left_as_it_is() {
    let fixture = Fixture::new();
    for bytes in [
        b"another-project\n".as_slice(),
        b"",
        b"no newline",
        b"two\nlines\n",
    ] {
        fs::write(fixture.pointer(), bytes).unwrap();
        refused_unchanged(&fixture, ".orch-project", || fixture.run());
    }
    fs::remove_file(fixture.pointer()).unwrap();
    let canary = fixture.root.join("canary");
    fs::write(&canary, format!("{}\n", fixture.id())).unwrap();
    symlink(&canary, fixture.pointer()).unwrap();
    refused_unchanged(&fixture, "symbolic link", || fixture.run());
}

#[test]
fn a_record_or_override_that_conflicts_is_refused() {
    let fixture = Fixture::new();
    fixture.run().unwrap();
    fs::remove_file(fixture.pointer()).unwrap();
    let other = fixture.root.join("other");
    refused_unchanged(&fixture, "project record", || fixture.over(&other));
    // The record is written after the database is durable, so one that names a
    // directory without it, or a directory that is gone, is not a fresh start.
    fs::remove_file(fixture.data().join("orch.db")).unwrap();
    refused_unchanged(&fixture, "no database", || fixture.run());
    fs::remove_dir_all(fixture.data()).unwrap();
    refused_unchanged(&fixture, "project record", || fixture.run());
    fs::write(fixture.record(), b"relative\n").unwrap();
    refused_unchanged(&fixture, "project record", || fixture.run());
}

#[test]
fn residual_state_in_the_destination_is_refused_unchanged() {
    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    private(&data);
    fs::write(data.join("notes.txt"), b"unrelated").unwrap();
    refused_unchanged(&fixture, "refused", || fixture.over(&data));

    // The same beside a lock file, whatever it holds.
    fs::write(data.join("orch.lock"), b"canary").unwrap();
    mode(&data.join("orch.lock"), 0o600);
    refused_unchanged(&fixture, "refused", || fixture.over(&data));
    fs::remove_file(data.join("notes.txt")).unwrap();
    private(&data.join("backups"));
    fs::write(data.join("backups/kept"), b"a backup").unwrap();
    refused_unchanged(&fixture, "refused", || fixture.over(&data));
    fs::remove_dir_all(data.join("backups")).unwrap();

    fs::write(data.join("restore-in-progress"), b"marker").unwrap();
    mode(&data.join("restore-in-progress"), 0o600);
    refused_unchanged(&fixture, "restore", || fixture.over(&data));
    fs::remove_file(data.join("restore-in-progress")).unwrap();

    // Somebody else's database is neither migrated nor rewritten.
    let database = data.join("orch.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch("CREATE TABLE theirs(x); INSERT INTO theirs VALUES (1);")
        .unwrap();
    drop(connection);
    mode(&database, 0o600);
    refused_unchanged(&fixture, "not an orch database", || fixture.over(&data));
    assert!(!fixture.home.exists());
}

#[test]
fn two_projects_cannot_share_a_destination() {
    let fixture = Fixture::new();
    let second = fixture.root.join("second");
    private(&second);
    let shared = fixture.root.join("shared");
    fixture.over(&shared).unwrap();
    for home in [fixture.home.clone(), fixture.root.join("second-home")] {
        refused_unchanged(&fixture, "another project", || {
            init(&second, &home, Some(&shared), false, &mut |_| Ok(()))
        });
    }
    // The first project's own retry still completes.
    assert!(!fixture.over(&shared).unwrap().created);
}

#[test]
fn a_published_project_never_gets_a_second_database() {
    let fixture = Fixture::new();
    fixture.run().unwrap();
    let home = fixture.root.join("second-home");
    let elsewhere = fixture.root.join("elsewhere");
    let none = |_: Step<'_>| Ok(());
    refused_unchanged(&fixture, "pointer", || {
        init(&fixture.project, &home, None, false, &mut { none })
    });
    refused_unchanged(&fixture, "pointer", || {
        init(&fixture.project, &home, Some(&elsewhere), false, &mut {
            none
        })
    });
    private(&elsewhere);
    refused_unchanged(&fixture, "pointer", || {
        init(&fixture.project, &home, Some(&elsewhere), false, &mut {
            none
        })
    });
}

#[test]
fn a_database_that_records_another_directory_is_refused() {
    let fixture = Fixture::new();
    fixture.run().unwrap();
    let connection = rusqlite::Connection::open(fixture.data().join("orch.db")).unwrap();
    connection
        .execute_batch(
            "UPDATE daemon_config SET value='/synthetic/other' WHERE key='project-directory'",
        )
        .unwrap();
    drop(connection);
    refused_unchanged(&fixture, "another project directory", || fixture.run());
}

#[test]
fn owners_and_modes_are_checked_before_any_write() {
    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    private(&data);
    mode(&data, 0o750);
    refused_unchanged(&fixture, "no group or other access", || fixture.over(&data));
    mode(&data, 0o700);
    fs::write(data.join("orch.lock"), b"canary").unwrap();
    mode(&data.join("orch.lock"), 0o644);
    refused_unchanged(&fixture, "no group or other access", || fixture.over(&data));

    private(&fixture.home);
    mode(&fixture.home, 0o755);
    refused_unchanged(&fixture, "no group or other access", || fixture.run());
    mode(&fixture.home, 0o700);
    private(&fixture.home.join("projects"));
    mode(&fixture.home.join("projects"), 0o755);
    refused_unchanged(&fixture, "no group or other access", || fixture.run());
}

#[test]
fn an_entry_that_cannot_be_read_is_not_absent() {
    // Root reads mode 000; the ordinary run exercises the denial.
    if nix::unistd::geteuid().is_root() {
        return;
    }
    let fixture = Fixture::new();
    fs::write(fixture.pointer(), format!("{}\n", fixture.id())).unwrap();
    mode(&fixture.pointer(), 0o000);
    refused_unchanged(&fixture, "denied", || fixture.run());
    fs::remove_file(fixture.pointer()).unwrap();
    private(&fixture.home);
    private(&fixture.home.join("projects"));
    fs::write(fixture.record(), b"/synthetic\n").unwrap();
    mode(&fixture.record(), 0o000);
    refused_unchanged(&fixture, "denied", || fixture.run());
}

#[test]
fn a_separate_lock_holder_is_refused_unchanged() {
    let fixture = Fixture::new();
    let data = fixture.root.join("data");
    let lock = DataDir::acquire(&data, &holder()).unwrap();
    refused_unchanged(&fixture, "held", || fixture.over(&data));
    drop(lock);
    let project = ConfinedDir::open(&fixture.project).unwrap();
    let busy = project.lock(FlockArg::LockExclusiveNonblock).unwrap();
    refused_unchanged(&fixture, "another init", || fixture.over(&data));
    drop(busy);
    refused_unchanged(&fixture, "choose another folder", || fixture.over(&data));
}

#[test]
fn concurrent_callers_leave_exactly_one_owner() {
    fn race<T: Send>(callers: Vec<Box<dyn FnOnce() -> T + Send + '_>>) -> Vec<T> {
        let barrier = std::sync::Barrier::new(callers.len());
        std::thread::scope(|scope| {
            let threads: Vec<_> = callers
                .into_iter()
                .map(|caller| {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        caller()
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        })
    }
    for _ in 0..8 {
        // One project, one home: whoever gets in seeds, the rest are refused
        // or find it done.
        let fixture = Fixture::new();
        type Caller<'a> = Box<dyn FnOnce() -> Result<Initialized, InitError> + Send + 'a>;
        let results = race(
            (0..4)
                .map(|_| Box::new(|| fixture.run()) as Caller<'_>)
                .collect(),
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, Ok(done) if done.created))
                .count(),
            1
        );
        assert_seeded_once(&fixture.data());

        // Two projects, one destination.
        let fixture = Fixture::new();
        let second = fixture.root.join("second");
        private(&second);
        let shared = fixture.root.join("shared");
        let results = race(vec![
            Box::new(|| fixture.over(&shared)),
            Box::new(|| {
                init(
                    &second,
                    &fixture.home,
                    Some(&shared),
                    false,
                    &mut |_| Ok(()),
                )
            }),
        ]);
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_seeded_once(&shared);
        assert_ne!(fixture.published(), second.join(".orch-project").exists());

        // Two projects can start together in the same shared home.
        let fixture = Fixture::new();
        let second = fixture.root.join("second");
        private(&second);
        let results = race(vec![
            Box::new(|| fixture.run()),
            Box::new(|| init(&second, &fixture.home, None, false, &mut |_| Ok(()))),
        ]);
        for result in results {
            let done = result.unwrap();
            assert!(done.created);
            assert_seeded_once(&done.data_dir);
        }

        // One project, two homes: one database is published.
        let fixture = Fixture::new();
        let other = fixture.root.join("other-home");
        let results = race(vec![
            Box::new(|| fixture.run()),
            Box::new(|| init(&fixture.project, &other, None, false, &mut |_| Ok(()))),
        ]);
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        let databases = [&fixture.home, &other]
            .iter()
            .filter(|home| home.join(fixture.id()).join("orch.db").exists())
            .count();
        assert_eq!(databases, 1);
    }
}
