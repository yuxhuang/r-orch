//! R138: a restore whose process is killed before or after any change that it
//! makes to the disk leaves the live state unchanged, a marker that refuses
//! every start, or the restore complete.
//!
//! A child of this test binary runs the facade's own restore on an invented
//! project, answers its question, and from that answer on hears of every change
//! from the [`cut`] calls beside the restore's steps. The first child records
//! them and holds the tree to what it heard: nothing may differ between one
//! change and the next. Then one child per recorded point kills itself there, and
//! the parent judges what is left.
//!
//! This proves the death of a process. The page cache outlives it, so it proves
//! nothing about a sudden loss of power.
use super::*;
use crate::{
    blob::DiskBlobStore,
    sqlite::restore::{
        PRE_RESTORE, STAGING,
        cut::{self, Edge},
    },
};
use nix::{
    fcntl::{OFlag, open, openat},
    sys::{
        signal::{Signal, raise},
        stat::{Mode, fstat},
    },
    unistd::{UnlinkatFlags, unlinkat},
};
use std::{
    collections::{BTreeMap, HashMap},
    io::Write as _,
    os::{
        fd::AsFd as _,
        unix::{fs::MetadataExt, process::ExitStatusExt},
    },
    process::{Child, Command, ExitStatus, Stdio},
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

/// The point of a child that runs to its end and dies nowhere.
const RECORD: &str = "record";
/// The parent's files in the folder. None of them is part of the restore.
const PROOF_FILE: &str = "kill-proof";
const TRACE: &str = "trace";
const STAGED: &str = "staged.json";
/// The lock of the data directory, whose text every locker rewrites.
const LIVE_LOCK: &str = "data/orch.lock";
/// A file that the replaced state has under `repos/` and under `spool/`, so
/// that a restore that leaves either in place is seen.
const REPLACED_PAYLOAD: &str = "of-the-replaced-state";
/// Where a backup lies that is not below `backups/`.
const OUTSIDE: &str = "backup";
/// A line of the trace that tells of a change that no point announced.
const UNSEEN: &str = "unannounced change";
/// What an earlier dead restore left, by names that this run cannot draw.
const OLD_STAGING: &str = "restore-staging-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OLD_TEMPORARY: &str = "restore-in-progress.tmp-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const OLD_REPLACED: &str = "pre-restore-20250101T000000.000000000Z";
const MEMBERS: [&str; 7] = [
    "orch.db",
    "orch.db-wal",
    "orch.db-shm",
    "blobs",
    "repos",
    "spool",
    "generation",
];
/// What an installed restore leaves at live names.
const INSTALLED: [&str; 5] = ["blobs", "generation", "orch.db", "repos", "spool"];
/// The points that divide what a death has to leave.
const PUBLISHED: &str = "after rename data/restore-in-progress <- data/restore-in-progress.tmp-*";
const SCRATCH_GONE: &str = "after unlink data/restore-staging-*";
const MARKER_GONE: &str = "after unlink data/restore-in-progress";
const HALF_COPIED: &str = "mid write data/restore-staging-*/orch.db";

/// Every entry below a folder: its inode, its mode and its bytes.
type Tree = BTreeMap<PathBuf, (u64, u32, Vec<u8>)>;

/// What a snapshot of a folder leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum View {
    /// Nothing: the parent's own files are part of it.
    Whole,
    /// The parent's own files.
    Restore,
    /// Those, and the text in [`LIVE_LOCK`], which a refusal rewrites. Every
    /// other file counts by its bytes, one of the same name included.
    Refusal,
    /// Those of [`View::Restore`], and the bytes of every database file, which
    /// is looked at by size and time alone. The recording child takes this view
    /// while SQLite holds its files: closing any other descriptor of one of
    /// them would let go of the process's locks on it.
    Watched,
}

/// The folder as it stands. No file that `view` takes no bytes of is opened.
fn everything(root: &Path, view: View) -> Tree {
    let mut found = Tree::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).expect("an entry");
        let below = path.strip_prefix(root).expect("below the folder");
        let database = path
            .file_name()
            .is_some_and(|name| name.as_encoded_bytes().starts_with(b"orch.db"));
        let bytes = if meta.is_dir() {
            for entry in fs::read_dir(&path).expect("a directory") {
                pending.push(entry.expect("an entry").path());
            }
            Vec::new()
        } else if meta.is_file() {
            if view == View::Refusal && below == Path::new(LIVE_LOCK) {
                Vec::new()
            } else if view == View::Watched && database {
                format!("{} {} {}", meta.len(), meta.mtime(), meta.mtime_nsec()).into_bytes()
            } else {
                fs::read(&path).expect("a file")
            }
        } else {
            fs::read_link(&path)
                .expect("a link")
                .into_os_string()
                .into_encoded_bytes()
        };
        let parents_own = [PROOF_FILE, TRACE, STAGED]
            .iter()
            .any(|name| below == Path::new(name));
        if view == View::Whole || !parents_own {
            found.insert(below.to_owned(), (meta.ino(), meta.mode(), bytes));
        }
    }
    found
}

/// Every entry of a folder by name, type and bytes: what two folders that hold
/// the same have in common.
fn contents(dir: &Path) -> Vec<(PathBuf, u32, Vec<u8>)> {
    everything(dir, View::Restore)
        .into_iter()
        .map(|(below, (_, mode, bytes))| (below, mode & nix::libc::S_IFMT, bytes))
        .collect()
}

/// The paths at which two trees differ.
fn differences(before: &Tree, after: &Tree) -> Vec<PathBuf> {
    let mut paths: Vec<_> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .cloned()
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

type Members = BTreeMap<&'static str, BTreeMap<PathBuf, Vec<u8>>>;

/// The state members that `dir` holds, with their bytes.
fn members(dir: &Path) -> Members {
    MEMBERS
        .into_iter()
        .filter_map(|name| {
            let path = dir.join(name);
            let found = match fs::symlink_metadata(&path) {
                Ok(meta) if meta.is_dir() => everything(&path, View::Restore)
                    .into_iter()
                    .map(|(below, (_, _, bytes))| (below, bytes))
                    .collect(),
                Ok(_) => BTreeMap::from([(PathBuf::new(), fs::read(&path).expect("a member"))]),
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::NotFound);
                    return None;
                }
            };
            Some((name, found))
        })
        .collect()
}

/// The names in `dir` that begin with `start`, sorted.
fn names(dir: &Path, start: &str) -> Vec<String> {
    let mut found: Vec<_> = fs::read_dir(dir)
        .expect("a directory")
        .map(|entry| entry.expect("an entry").file_name())
        .map(|name| name.into_string().expect("a text name"))
        .filter(|name| name.starts_with(start))
        .collect();
    found.sort();
    found
}

/// The one backup of the folder.
fn backup_of(root: &Path) -> PathBuf {
    if root.join(OUTSIDE).is_dir() {
        return root.join(OUTSIDE);
    }
    let backups = root.join("data/backups");
    let mut found = names(&backups, "");
    found.retain(|name| !name.starts_with(PRE_RESTORE));
    assert_eq!(found.len(), 1, "{found:?}");
    backups.join(&found[0])
}

/// Put `bytes` into the live blob store and register them.
fn add_blob(fixture: &Fixture, data: &DataDir, bytes: &[u8]) {
    let hash = DiskBlobStore::open(data.root())
        .expect("the blob store")
        .put(bytes)
        .expect("an invented blob");
    let conn = Connection::open(fixture.live()).expect("the live database");
    conn.execute(
        "INSERT INTO blobs VALUES('p',?1,?2,'disk',0,NULL)",
        (
            hash.to_string(),
            i64::try_from(bytes.len()).expect("a small blob"),
        ),
    )
    .expect("its registration");
    conn.close().expect("a closed database");
}

/// What the parent writes to the child's standard input and, byte for byte,
/// into the folder: a random value, the folder's device and inode, and the
/// point where the child dies.
fn handoff(proof: &str, folder: (u64, u64), cut: &str) -> Vec<u8> {
    let (device, inode) = folder;
    format!("{proof}\n{device}\n{inode}\n{cut}\n").into_bytes()
}

/// How the parent hands the folder to a child. Every form but the first has to
/// leave the folder as it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handoff {
    Proven,
    /// Started alone: the proof stands and nothing is on the standard input.
    NoInput,
    /// The right words, from a file and not from a pipe.
    FileInput,
    /// A pipe that closes with nothing in it.
    EmptyInput,
    NoProofFile,
    OtherProof,
    OtherCut,
    /// Pipe and proof agree on a device that is not the folder's.
    OtherDevice,
    /// Pipe and proof agree on an inode that is not the folder's.
    OtherInode,
}

/// A folder made ready for one child: what its standard input will be.
struct Handed {
    cut: String,
    input: Input,
}

enum Input {
    Pipe(Vec<u8>),
    Null,
    File(PathBuf),
}

/// Where [`Handoff::FileInput`] keeps the words.
const INPUT_FILE: &str = "handoff";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Layout {
    /// The backup is below `backups/`, beside what a dead restore left.
    Beside,
    /// The backup is elsewhere and the data directory has no `backups/`.
    Outside,
}

/// A point that a child passed: its name, and what it named on this run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Passed {
    name: String,
    target: String,
}

struct Ran {
    status: ExitStatus,
    passed: Vec<Passed>,
}

/// A project whose full backup holds three blobs (the run's own and two added
/// here) and its database, and whose live state has moved on since and has all
/// seven members.
struct Case {
    fixture: Fixture,
    root: PathBuf,
    before: Members,
    backup: Tree,
}

impl Case {
    async fn new(layout: Layout) -> Self {
        let mut fixture = Fixture::new().await;
        // The child works here: private, whatever the umask of the run.
        fs::set_permissions(fixture.temp.path(), fs::Permissions::from_mode(0o700))
            .expect("a private root");
        let data = DataDir::acquire(&fixture.data_dir, &holder()).expect("the lock");
        add_blob(&fixture, &data, b"invented blob of the backup, one");
        add_blob(&fixture, &data, b"invented blob of the backup, two");
        fs::remove_dir_all(&fixture.backup).expect("the backup without blobs");
        let copy = backup::copy(
            &data,
            &DeletionExclusion::default(),
            "p",
            "synthetic-generation1",
        )
        .expect("a full backup");
        fixture.backup = fixture.data_dir.join("backups").join(&copy.directory);
        fixture.files = copy
            .files
            .into_iter()
            .map(|file| (file.name, file.size, file.sha256))
            .collect();
        fixture.write_manifest();

        fixture.change_live(
            "INSERT INTO daemon_config(key,value,revision) VALUES('synthetic-later','1',1)",
        );
        add_blob(&fixture, &data, b"invented blob made after the backup");
        drop(data);
        // What a daemon that did not close its database leaves.
        for name in ["orch.db-wal", "orch.db-shm", "generation"] {
            write_file(&fixture.data_dir.join(name), name.as_bytes());
        }
        for member in ["repos", "spool"] {
            write_file(
                &fixture.data_dir.join(member).join(REPLACED_PAYLOAD),
                member.as_bytes(),
            );
        }

        let dead = fixture.data_dir.join(OLD_STAGING);
        fs::create_dir(&dead).expect("a dead staging directory");
        write_file(&dead.join("orch.db"), b"never read");
        write_file(&fixture.data_dir.join(OLD_TEMPORARY), b"never read");
        let root = fixture.temp.path().canonicalize().expect("its root");
        match layout {
            Layout::Beside => fs::DirBuilder::new()
                .mode(0o700)
                .create(fixture.data_dir.join("backups").join(OLD_REPLACED))
                .expect("a dead directory for the replaced state"),
            Layout::Outside => {
                fs::rename(&fixture.backup, root.join(OUTSIDE)).expect("the backup moves out");
                fixture.backup = root.join(OUTSIDE);
                fs::remove_dir(fixture.data_dir.join("backups")).expect("no backups/");
            }
        }

        let before = members(&fixture.data_dir);
        assert_eq!(before.len(), MEMBERS.len(), "every member is replaced");
        let backup = everything(&fixture.backup, View::Restore);
        Self {
            fixture,
            root,
            before,
            backup,
        }
    }

    /// Put the proof into the folder and make the child's standard input ready.
    fn hand(&self, cut: &str, given: Handoff) -> Handed {
        let meta = fs::symlink_metadata(&self.root).expect("the folder");
        let mut folder = (meta.dev(), meta.ino());
        match given {
            Handoff::OtherDevice => folder.0 += 1,
            Handoff::OtherInode => folder.1 += 1,
            _ => {}
        }
        let proof = nanoid::nanoid!(32);
        let words = handoff(&proof, folder, cut);
        let written = match given {
            Handoff::OtherProof => handoff(&nanoid::nanoid!(32), folder, cut),
            Handoff::OtherCut => handoff(&proof, folder, "before create nothing"),
            _ => words.clone(),
        };
        if given != Handoff::NoProofFile {
            write_file(&self.root.join(PROOF_FILE), &written);
        }
        let input = match given {
            Handoff::NoInput => Input::Null,
            Handoff::FileInput => {
                let path = self.root.join(INPUT_FILE);
                write_file(&path, &words);
                Input::File(path)
            }
            Handoff::EmptyInput => Input::Pipe(Vec::new()),
            _ => Input::Pipe(words),
        };
        Handed {
            cut: cut.to_owned(),
            input,
        }
    }

    /// Run the child to its end or its death. It is killed at the bound, and
    /// reaped however this returns. This is the one place that starts it.
    fn run(&self, handed: Handed) -> Ran {
        struct Reaped(Child);
        impl Drop for Reaped {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let cut = handed.cut.as_str();
        let selector = concat!(module_path!(), "::killed_restore_child")
            .split_once("::")
            .expect("a module path")
            .1;
        let mut command = Command::new(std::env::current_exe().expect("this test binary"));
        command
            .args(["--exact", selector, "--test-threads", "1", "--nocapture"])
            .env_clear()
            .env("HOME", &self.root)
            .env("TMPDIR", &self.root)
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", self.root.join("global.yml"))
            .env("ORCH_DATA_HOME", self.root.join("daemons"))
            // The folder that the child opens. No path reaches it otherwise.
            .current_dir(&self.root)
            .stdout(Stdio::null());
        command.stdin(match &handed.input {
            Input::Pipe(_) => Stdio::piped(),
            Input::Null => Stdio::null(),
            Input::File(path) => Stdio::from(fs::File::open(path).expect("the words")),
        });
        let mut child = Reaped(command.spawn().expect("the child"));
        if let (Some(mut pipe), Input::Pipe(words)) = (child.0.stdin.take(), &handed.input) {
            // A child that ends without reading has closed its end.
            if let Err(error) = pipe.write_all(words) {
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe, "{cut}");
            }
        }
        let bound = Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.0.try_wait().expect("the child's status") {
                break status;
            }
            assert!(Instant::now() < bound, "the child did not end at {cut}");
            std::thread::sleep(Duration::from_millis(5));
        };
        let passed = match fs::read_to_string(self.root.join(TRACE)) {
            Ok(trace) => trace
                .lines()
                .map(|line| {
                    let (name, target) = line.split_once('\t').expect("a line of the trace");
                    Passed {
                        name: name.to_owned(),
                        target: target.to_owned(),
                    }
                })
                .collect(),
            Err(error) => {
                assert_eq!(error.kind(), io::ErrorKind::NotFound);
                Vec::new()
            }
        };
        Ran { status, passed }
    }

    fn data_dir(&self) -> &Path {
        &self.fixture.data_dir
    }

    /// A daemon's start, as far as it goes before SQLite is opened: 1.0's
    /// lock, then the data directory, taken or refused.
    fn start(&self) -> std::result::Result<(), DataDirError> {
        let mut daemon = holder();
        daemon.kind = LockKind::Daemon;
        let legacy = LegacyGuard::acquire(&self.fixture.project.join(STATE))?;
        DataDir::acquire_linked_for_start(self.data_dir(), &daemon, legacy).map(drop)
    }

    /// The restore is in place: the staged state at the live names, the replaced
    /// one byte for byte aside, and nothing of the restore left.
    fn assert_complete(&self, case: &str) {
        let staged: serde_json::Value =
            serde_json::from_slice(&fs::read(self.root.join(STAGED)).expect("the child staged"))
                .expect("its record");
        let text = |key: &str| staged[key].as_str().expect("a text");
        let live = members(self.data_dir());
        assert_eq!(
            live.keys().copied().collect::<Vec<_>>(),
            INSTALLED,
            "{case}"
        );
        assert_eq!(
            crate::blob::BlobHash::of(&live["orch.db"][Path::new("")]).to_string(),
            text("database_sha256"),
            "{case}"
        );
        assert_eq!(
            live["generation"][Path::new("")],
            text("generation").as_bytes(),
            "{case}"
        );
        self.assert_payload(case);
        assert_eq!(
            members(&self.data_dir().join("backups").join(text("pre_restore"))),
            self.before,
            "{case}"
        );
        assert_eq!(
            names(self.data_dir(), "restore-"),
            Vec::<String>::new(),
            "{case}"
        );
    }

    /// The live blobs and repositories are the backup's, entry for entry, and
    /// the spool is a directory with nothing in it.
    fn assert_payload(&self, case: &str) {
        for member in ["blobs", "repos"] {
            assert_eq!(
                contents(&self.data_dir().join(member)),
                contents(&self.fixture.backup.join(member)),
                "{case}: {member}/"
            );
        }
        assert_eq!(
            contents(&self.data_dir().join("spool")),
            [(PathBuf::new(), nix::libc::S_IFDIR, Vec::new())],
            "{case}: spool/"
        );
    }

    /// A second restore runs to its end over whatever is there: the backup's
    /// rows and blobs are live, and of the directories for replaced states only
    /// the `kept` that hold one are left.
    fn assert_restores_again(&self, kept: usize, case: &str) {
        let (result, _) = self.fixture.restore(Consent::Flag);
        result.unwrap_or_else(|error| panic!("{case}: {error}"));
        let later: i64 = confirm::open_alone(&self.fixture.live())
            .expect("the restored database")
            .query_row(
                "SELECT count(*) FROM daemon_config WHERE key='synthetic-later'",
                [],
                |row| row.get(0),
            )
            .expect("its rows");
        assert_eq!(later, 0, "{case}");
        self.assert_payload(case);
        assert_eq!(
            names(self.data_dir(), "restore-"),
            Vec::<String>::new(),
            "{case}"
        );
        let backups = self.data_dir().join("backups");
        let replaced = names(&backups, PRE_RESTORE);
        assert_eq!(replaced.len(), kept, "{case}: {replaced:?}");
        for name in replaced {
            assert!(backups.join(name).join("orch.db").is_file(), "{case}");
        }
    }

    /// A marker stands: a start and a second restore are refused, and nothing
    /// below the folder differs after either, the marker, what is staged and
    /// what was replaced included.
    fn assert_refused(&self, case: &str) {
        assert!(self.data_dir().join(marker::NAME).is_file(), "{case}");
        let standing = everything(&self.root, View::Refusal);
        let error = self.start().expect_err("a start beside a marker");
        assert!(
            matches!(error, DataDirError::UnfinishedRestore),
            "{case}: {error}"
        );
        self.assert_unchanged(&standing, &format!("{case}: a refused start"));
        let (result, _) = self.fixture.restore(Consent::Flag);
        let error = result.expect_err("a restore beside a marker");
        assert_eq!(error.exit_code(), 1, "{case}: {error}");
        assert!(error.to_string().contains(marker::NAME), "{case}: {error}");
        self.assert_unchanged(&standing, &format!("{case}: a refused restore"));
    }

    /// The tree is as it stood before the refusal.
    fn assert_unchanged(&self, standing: &Tree, refusal: &str) {
        assert_eq!(
            differences(standing, &everything(&self.root, View::Refusal)),
            Vec::<PathBuf>::new(),
            "{refusal} changed the tree"
        );
    }

    /// `--continue` finishes what the marker tells of.
    fn assert_continues(&self, case: &str) {
        resume(&self.fixture.place(&holder()))
            .unwrap_or_else(|error| panic!("{case}: {error}"))
            .unwrap_or_else(|| panic!("{case}: nothing was unfinished"));
        self.assert_complete(case);
    }

    /// No marker stands: a start is admitted, and there is nothing to continue
    /// or to abandon, so neither form moves a member.
    fn assert_nothing_unfinished(&self, case: &str) {
        let holder = holder();
        let place = self.fixture.place(&holder);
        assert!(!self.data_dir().join(marker::NAME).exists(), "{case}");
        self.start()
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        // A start makes the directories that it wants, such as `blobs/tmp`.
        let admitted = members(self.data_dir());
        let resumed = resume(&place).unwrap_or_else(|error| panic!("{case}: {error}"));
        assert!(resumed.is_none(), "{case}");
        let abandoned = abandon(&place).unwrap_or_else(|error| panic!("{case}: {error}"));
        assert!(!abandoned, "{case}");
        assert_eq!(members(self.data_dir()), admitted, "{case}");
    }
}

/// The parent's record of what a restore that nothing kills does to the disk.
fn record(runtime: &tokio::runtime::Runtime, layout: Layout) -> Vec<Passed> {
    let case = runtime.block_on(Case::new(layout));
    let ran = case.run(case.hand(RECORD, Handoff::Proven));
    assert!(ran.status.success(), "{layout:?}: {}", ran.status);
    let unseen: Vec<_> = ran
        .passed
        .iter()
        .filter(|passed| passed.name == UNSEEN)
        .collect();
    assert!(unseen.is_empty(), "{layout:?}: {unseen:#?}");
    case.assert_complete("uncut");
    assert_eq!(
        everything(&case.fixture.backup, View::Restore),
        case.backup,
        "{layout:?}"
    );

    // Every point has a name of its own, and what a name says without its count
    // is one thing.
    let mut points = BTreeSet::new();
    let mut targets: HashMap<&str, &str> = HashMap::new();
    for passed in &ran.passed {
        assert!(points.insert(&passed.name), "twice: {}", passed.name);
        let said = passed
            .name
            .split_once(" #")
            .map_or(passed.name.as_str(), |(said, _)| said);
        let first = targets.entry(said).or_insert(&passed.target);
        assert_eq!(
            *first, passed.target,
            "the name {said:?} stands for two targets"
        );
    }
    // A cut stands on each side of every change.
    for (index, passed) in ran.passed.iter().enumerate() {
        if let Some(change) = passed.name.strip_prefix("before ") {
            let after = format!("after {change}");
            assert!(
                ran.passed[index..].iter().any(|other| other.name == after),
                "no point after {change}"
            );
        }
    }
    let has = |name: &str| ran.passed.iter().any(|passed| passed.name == name);
    for (name, _, _) in &case.fixture.files {
        for done in ["create", "write", "sync"] {
            let point = format!("after {done} data/restore-staging-*/{name}");
            assert!(has(&point), "{layout:?}: no point {point}");
        }
    }
    // Each create and write of the staging has points of its own: none shares
    // them with the change that follows it.
    let shards = case
        .fixture
        .files
        .iter()
        .flat_map(|(name, _, _)| name.match_indices('/').skip(2).map(|(end, _)| &name[..end]));
    for made in ["blobs", "blobs/sha256", "repos", "generation", "spool"]
        .into_iter()
        .chain(shards)
    {
        let point = format!("after create data/restore-staging-*/{made}");
        assert!(has(&point), "{layout:?}: no point {point}");
    }
    let written = "after write data/restore-staging-*/generation";
    assert!(has(written), "{layout:?}: no point {written}");
    for name in MEMBERS {
        let out = format!("after rename data/backups/pre-restore-*/{name} <- data/{name}");
        assert!(has(&out), "{layout:?}: no point {out}");
    }
    for name in INSTALLED {
        let put = format!("after rename data/{name} <- data/restore-staging-*/{name}");
        assert!(has(&put), "{layout:?}: no point {put}");
    }
    for name in [HALF_COPIED, PUBLISHED, SCRATCH_GONE, MARKER_GONE] {
        assert!(has(name), "{layout:?}: no point {name}");
    }
    ran.passed
}

/// What the copy had done to the staging directory when the child died there.
fn assert_copied(case: &Case, point: &str) {
    let staging: Vec<_> = names(case.data_dir(), STAGING)
        .into_iter()
        .filter(|name| name != OLD_STAGING)
        .collect();
    let files = &case.fixture.files;
    // The state between a create and what follows it is the one named.
    let staged = || case.data_dir().join(&staging[0]);
    if let Some(made) = point.strip_prefix("after create data/restore-staging-*/") {
        if made == "blobs" {
            assert!(staged().join("blobs").is_dir(), "{point}");
            assert!(!staged().join("blobs/sha256").exists(), "{point}");
        } else if made == "generation" {
            let found = fs::read(staged().join("generation")).expect("the file just made");
            assert_eq!(found, b"", "{point}");
        } else if made
            .strip_prefix("blobs/sha256/")
            .is_some_and(|first| first.len() == 2)
        {
            let below = names(&staged().join(made), "");
            assert_eq!(below, Vec::<String>::new(), "{point}");
        }
    }
    if point == HALF_COPIED {
        let (name, size, _) = files
            .iter()
            .find(|file| file.0 == "orch.db")
            .expect("its row");
        let copied =
            fs::read(case.data_dir().join(&staging[0]).join(name)).expect("the file half written");
        assert_eq!(copied.len() as u64, size / 2, "{point}");
        assert!(
            fs::read(case.fixture.backup.join(name))
                .expect("its source")
                .starts_with(&copied),
            "{point}"
        );
        return;
    }
    let Some(done) = files
        .iter()
        .position(|file| point == format!("after sync data/restore-staging-*/{}", file.0))
    else {
        return;
    };
    let directory = case.data_dir().join(&staging[0]);
    let copied: BTreeMap<_, _> = everything(&directory, View::Restore)
        .into_iter()
        .filter(|(below, _)| directory.join(below).is_file())
        .map(|(below, (_, _, bytes))| (below, bytes))
        .collect();
    let expected: BTreeMap<_, _> = files[..=done]
        .iter()
        .map(|file| {
            (
                PathBuf::from(&file.0),
                fs::read(case.fixture.backup.join(&file.0)).expect("its source"),
            )
        })
        .collect();
    assert_eq!(copied, expected, "{point}");
}

/// Kill a child at the point `index` and judge what it leaves, with every form
/// of recovery that the state allows or refuses.
fn judge(runtime: &tokio::runtime::Runtime, layout: Layout, points: &[Passed], index: usize) {
    let at = |name: &str| {
        points
            .iter()
            .position(|point| point.name == name)
            .unwrap_or_else(|| panic!("no point {name}"))
    };
    let point = points[index].name.as_str();
    let label = format!("{layout:?} {index} {point}");
    let killed = || {
        let case = runtime.block_on(Case::new(layout));
        let ran = case.run(case.hand(point, Handoff::Proven));
        assert_eq!(
            ran.status.signal(),
            Some(nix::libc::SIGKILL),
            "{label}: {}",
            ran.status
        );
        assert_eq!(
            ran.passed
                .iter()
                .map(|passed| &passed.name)
                .collect::<Vec<_>>(),
            points[..=index]
                .iter()
                .map(|passed| &passed.name)
                .collect::<Vec<_>>(),
            "{label}"
        );
        assert_eq!(
            everything(&case.fixture.backup, View::Restore),
            case.backup,
            "{label}"
        );
        case
    };

    let case = killed();
    if index < at(PUBLISHED) {
        // Nothing was replaced.
        assert_eq!(members(case.data_dir()), case.before, "{label}");
        assert_copied(&case, point);
        case.assert_nothing_unfinished(&label);
        assert_eq!(members(case.data_dir()), case.before, "{label}");
        case.assert_restores_again(1, &label);
    } else if index < at(MARKER_GONE) {
        case.assert_refused(&label);
        case.assert_continues(&label);
        assert_eq!(
            everything(&case.fixture.backup, View::Restore),
            case.backup,
            "{label}"
        );
        case.assert_restores_again(2, &label);

        // The same death again, taken back where the scratch directory stands.
        let case = killed();
        let holder = holder();
        let place = case.fixture.place(&holder);
        let standing = everything(&case.root, View::Refusal);
        let abandoned = abandon(&place);
        if index < at(SCRATCH_GONE) {
            assert!(
                abandoned.unwrap_or_else(|error| panic!("{label}: {error}")),
                "{label}"
            );
            assert_eq!(members(case.data_dir()), case.before, "{label}");
            assert_eq!(
                names(case.data_dir(), "restore-"),
                Vec::<String>::new(),
                "{label}"
            );
            assert_eq!(
                everything(&case.fixture.backup, View::Restore),
                case.backup,
                "{label}"
            );
            case.assert_restores_again(1, &label);
        } else {
            // R138: forward, with the scratch directory gone, only continues.
            let error = abandoned.expect_err("an abandonment without the scratch directory");
            assert!(
                error
                    .to_string()
                    .ends_with("staging is gone; use --continue"),
                "{label}: {error}"
            );
            case.assert_unchanged(&standing, &format!("{label}: a refused abandonment"));
            case.assert_refused(&label);
            case.assert_continues(&label);
            assert_eq!(
                everything(&case.fixture.backup, View::Restore),
                case.backup,
                "{label}"
            );
            case.assert_restores_again(2, &label);
        }
    } else {
        case.assert_complete(&label);
        case.assert_nothing_unfinished(&label);
        case.assert_restores_again(2, &label);
    }
}

#[test]
fn a_restore_killed_at_every_step_leaves_a_refused_or_complete_state() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
    };
    let first = runtime();
    let beside = record(&first, Layout::Beside);
    let outside = record(&first, Layout::Outside);
    let named: BTreeSet<&str> = beside.iter().map(|point| point.name.as_str()).collect();
    let mut plan: Vec<(Layout, usize)> = (0..beside.len())
        .map(|index| (Layout::Beside, index))
        .collect();
    plan.extend(
        outside
            .iter()
            .enumerate()
            .filter(|(_, point)| !named.contains(point.name.as_str()))
            .map(|(index, _)| (Layout::Outside, index)),
    );
    assert!(
        plan.iter().any(|&(layout, index)| layout == Layout::Outside
            && outside[index].name == "after create data/backups"),
        "the making of backups/ is not cut"
    );

    let next = AtomicUsize::new(0);
    let died = Mutex::new(BTreeSet::new());
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .min(16);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                let runtime = runtime();
                while let Some(&(layout, index)) = plan.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let points = match layout {
                        Layout::Beside => &beside,
                        Layout::Outside => &outside,
                    };
                    judge(&runtime, layout, points, index);
                    died.lock()
                        .expect("the points died at")
                        .insert(points[index].name.clone());
                }
            });
        }
    });
    let recorded: BTreeSet<String> = beside
        .iter()
        .chain(&outside)
        .map(|point| point.name.clone())
        .collect();
    let died = died.into_inner().expect("the points died at");
    assert_eq!(died, recorded, "a recorded change was never cut");
    for &(layout, index) in &plan {
        let points = match layout {
            Layout::Beside => &beside,
            Layout::Outside => &outside,
        };
        eprintln!("cut {layout:?} {index} {}", points[index].name);
    }
}

#[test]
fn a_kill_child_without_the_parents_proof_ends_and_touches_nothing() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    for given in [
        Handoff::NoInput,
        Handoff::FileInput,
        Handoff::EmptyInput,
        Handoff::NoProofFile,
        Handoff::OtherProof,
        Handoff::OtherCut,
        Handoff::OtherDevice,
        Handoff::OtherInode,
    ] {
        let case = runtime.block_on(Case::new(Layout::Beside));
        let handed = case.hand(RECORD, given);
        // Everything counts: a child that locks anything writes the holder
        // text, and a proof that is refused stays as it was.
        let untouched = everything(&case.root, View::Whole);
        let ran = case.run(handed);
        assert!(ran.status.success(), "{given:?}: {}", ran.status);
        assert_eq!(ran.passed, [], "{given:?}");
        assert_eq!(
            differences(&untouched, &everything(&case.root, View::Whole)),
            Vec::<PathBuf>::new(),
            "{given:?}"
        );
    }
}

#[test]
fn a_refusal_comparison_leaves_out_only_the_text_of_the_live_lock() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let root = temp.path();
    let locks = [LIVE_LOCK, "data/backups/orch.lock", "project/orch.lock"];
    for lock in locks {
        fs::create_dir_all(root.join(lock).parent().expect("its folder")).expect("a folder");
        write_file(&root.join(lock), b"one holder");
    }
    let standing = everything(root, View::Refusal);
    for lock in locks {
        write_file(&root.join(lock), b"another holder");
    }
    assert_eq!(
        differences(&standing, &everything(root, View::Refusal)),
        [PathBuf::from(locks[1]), PathBuf::from(locks[2])]
    );
}

#[test]
fn the_recording_view_opens_no_database_file() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let root = temp.path();
    let files = ["orch.db", "orch.db-journal", "orch.db-shm", "orch.db-wal"];
    let mode = |name: &str, mode: u32| {
        fs::set_permissions(root.join(name), fs::Permissions::from_mode(mode)).expect("its mode");
    };
    // Nothing may open these, so a view that tries fails.
    for name in files {
        write_file(&root.join(name), b"as it was");
        mode(name, 0);
    }
    let standing = everything(root, View::Watched);
    for name in files {
        mode(name, 0o600);
        write_file(&root.join(name), b"longer than it was");
        mode(name, 0);
    }
    assert_eq!(
        differences(&standing, &everything(root, View::Watched)),
        files.map(PathBuf::from)
    );
}

/// What the child tells the parent of the changes that it hears of.
struct Witness {
    root: PathBuf,
    dies_at: String,
    trace: fs::File,
    counts: HashMap<String, usize>,
    /// For the child that records: the tree as the last change left it, and how
    /// many changes are under way.
    watch: Option<(Tree, usize)>,
}

impl Witness {
    fn line(&mut self, name: &str, target: &str) {
        self.trace
            .write_all(format!("{name}\t{target}\n").as_bytes())
            .expect("a line of the trace");
    }

    /// The tree may differ from what the last change left only inside a change.
    fn compare(&mut self, found: &Tree, at: &str) {
        let Some((left, _)) = &self.watch else {
            return;
        };
        let changed = differences(left, found);
        if !changed.is_empty() {
            self.line(UNSEEN, &format!("{at}: {changed:?}"));
        }
    }

    fn point(&mut self, edge: Edge, op: &str, targets: &[PathBuf]) {
        let real: Vec<_> = targets
            .iter()
            .map(|target| {
                target
                    .strip_prefix(&self.root)
                    .unwrap_or(target)
                    .display()
                    .to_string()
            })
            .collect();
        let said: Vec<_> = real.iter().map(|target| general(target)).collect();
        let edge_name = match edge {
            Edge::Before => "before",
            Edge::Mid => "mid",
            Edge::After => "after",
        };
        let said = format!("{edge_name} {op} {}", said.join(" <- "));
        let count = self.counts.entry(said.clone()).or_insert(0);
        *count += 1;
        let name = match *count {
            1 => said,
            count => format!("{said} #{count}"),
        };
        if let Some((_, open)) = &self.watch {
            let open = *open;
            match edge {
                Edge::Before => {
                    if open == 0 {
                        self.compare(&everything(&self.root, View::Watched), &name);
                    }
                    self.watch.as_mut().expect("watching").1 += 1;
                }
                Edge::Mid => {}
                Edge::After => {
                    let watch = self.watch.as_mut().expect("watching");
                    watch.1 -= 1;
                    if watch.1 == 0 {
                        watch.0 = everything(&self.root, View::Watched);
                    }
                }
            }
        }
        self.line(&name, &real.join(" <- "));
        if name == self.dies_at {
            raise(Signal::SIGKILL).expect("this process ends");
            unreachable!("SIGKILL cannot be held");
        }
    }
}

/// `target` with what this run drew at random left out. What the parent planted
/// keeps its name.
fn general(target: &str) -> String {
    let temporary = format!("{}.tmp-", marker::NAME);
    target
        .split('/')
        .map(|part| {
            if [OLD_STAGING, OLD_TEMPORARY, OLD_REPLACED].contains(&part) {
                part.to_owned()
            } else if let Some(start) = [STAGING, PRE_RESTORE, temporary.as_str()]
                .into_iter()
                .find(|start| part.starts_with(start))
            {
                format!("{start}*")
            } else {
                part.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// The folder and the point that the parent's own handoff vouches for.
///
/// The parent starts the child in the folder and writes the handoff into a pipe.
/// The folder is opened once. The device and inode that the handoff names have
/// to be those of the folder so held, and the proof in it has to be the handoff,
/// byte for byte. Only that proof is opened below it before then, and it is good
/// for one run. A test run that starts the child's test by itself has no proof
/// where it stands and does not read its standard input.
fn admitted() -> Option<(PathBuf, String)> {
    let folder = open(
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .ok()?;
    let proof = openat(
        &folder,
        PROOF_FILE,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .ok()?;
    let proof = fs::File::from(proof);
    if !proof.metadata().ok()?.is_file() {
        return None;
    }
    let input = io::stdin();
    if fstat(input.as_fd()).ok()?.st_mode & nix::libc::S_IFMT != nix::libc::S_IFIFO {
        return None;
    }
    let mut given = Vec::new();
    input.lock().take(4096).read_to_end(&mut given).ok()?;
    let mut lines = std::str::from_utf8(&given).ok()?.lines();
    let value = lines.next()?;
    let cut = lines.nth(2)?.to_owned();
    let held = fstat(&folder).ok()?;
    // The words are good only as the parent writes them for the folder held.
    if value.len() != 32 || given != handoff(value, (held.st_dev, held.st_ino), &cut) {
        return None;
    }
    let mut found = Vec::new();
    proof.take(4096).read_to_end(&mut found).ok()?;
    if found != given {
        return None;
    }
    unlinkat(&folder, PROOF_FILE, UnlinkatFlags::NoRemoveDir).ok()?;
    Some((std::env::current_dir().ok()?, cut))
}

/// The child of the tests above. Without their proof it ends at once.
#[test]
fn killed_restore_child() {
    let Some((root, dies_at)) = admitted() else {
        return;
    };
    let project = root.join("project");
    let data_dir = root.join("data");
    let holder = holder();
    let place = Place {
        project: &project,
        data_home: &root,
        data_dir: Some(&data_dir),
        holder: &holder,
    };
    let backup = fs::canonicalize(backup_of(&root)).expect("the backup");
    let witness = Rc::new(RefCell::new(Witness {
        root: root.clone(),
        trace: fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(root.join(TRACE))
            .expect("the trace"),
        counts: HashMap::new(),
        watch: None,
        dies_at: dies_at.clone(),
    }));

    let mut session = Session::open(&place).expect("both locks");
    let staged_at = root.join(STAGED);
    session.after_stage = Some(Box::new(move |boundary, staged| {
        if boundary == StageBoundary::Created {
            write_file(
                &staged_at,
                &serde_json::to_vec(&serde_json::json!({
                    "database_sha256": staged.database_sha256,
                    "generation": staged.generation,
                    "pre_restore": staged.pre_restore,
                }))
                .expect("a record"),
            );
        }
    }));
    session
        .restore(
            &place,
            &backup,
            false,
            &mut |preview| {
                // The consent. Every change from here on is heard.
                if matches!(preview, RestorePreview::Question) {
                    if dies_at == RECORD {
                        witness.borrow_mut().watch = Some((everything(&root, View::Watched), 0));
                    }
                    let witness = Rc::clone(&witness);
                    cut::arm(
                        root.clone(),
                        Box::new(move |edge, op, targets| {
                            witness.borrow_mut().point(edge, op, targets);
                        }),
                    );
                }
                Ok(true)
            },
            &mut |_, _| Ok(true),
        )
        .expect("a restore");
    cut::disarm();
    witness
        .borrow_mut()
        .compare(&everything(&root, View::Watched), "after the last change");
}
