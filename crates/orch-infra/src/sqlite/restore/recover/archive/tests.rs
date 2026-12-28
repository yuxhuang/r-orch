//! Invented data only. No process is started and no database is opened by
//! SQLite: the files that stand for databases are a few synthetic bytes.
use super::{
    binding::{Selection, Verified, verify, verify_with_boot},
    bounded_names,
    record::{BootId, Expected, Identity, Place, Record},
};
use crate::{
    blob::BlobHash,
    data_dir::{DataDir, Holder, LockKind, stopped::tests::snapshot},
    sqlite::{
        migrations::SCHEMA_VERSION,
        restore::{
            marker::{Confirmation, Direction, Marker, NAME, archive::ArchiveMarker},
            recover::{Command, Route},
        },
    },
};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::BTreeMap,
    ffi::OsStr,
    fs, io,
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

pub(super) const PROJECT: &str = "prj_test1";
pub(super) const BOOT: &str = "01234567-89ab-4cde-8fab-0123456789ab";
pub(super) const PRIOR_BOOT: &str = "fedcba98-7654-4321-8fed-cba987654321";
const DATABASE: &[u8] = b"synthetic installed database";
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
pub(super) const STAGING: &str = "restore-staging-0123456789abcdef0123456789abcdef";
const REPLACED: &str = "backups/pre-restore-20260101T000000.000000000Z";
pub(super) const ALL: &[&str] = &["project record", "project pointer"];

pub(super) fn digest(bytes: &[u8]) -> String {
    BlobHash::of(bytes).to_string()
}

pub(super) fn file(path: &Path, bytes: &[u8], mode: u32) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

pub(super) fn directory(path: &Path) {
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
}

pub(super) fn identity(path: &Path) -> Identity {
    Identity::of(&nix::sys::stat::lstat(path).unwrap())
}

pub(super) fn place(path: &Path) -> Place {
    Place {
        path: path.to_str().unwrap().to_owned(),
        identity: identity(path),
    }
}

/// An archive import that stopped with every member installed and nothing
/// published, on a destination that had neither discovery entry.
pub(super) struct Import {
    _temp: tempfile::TempDir,
    pub(super) base: PathBuf,
    pub(super) data: DataDir,
    root: PathBuf,
    pub(super) data_home: PathBuf,
    pub(super) project: PathBuf,
    pub(super) marker: ArchiveMarker,
    pub(super) record: Record,
}

impl Import {
    pub(super) fn new() -> Self {
        Self::with_data_name("data")
    }

    pub(super) fn with_data_name(name: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let holder = Holder {
            kind: LockKind::Restore,
            pid: 1,
            started_at: "2026-01-01T00:00:00Z".into(),
            binary_version: "test".into(),
            executable: "synthetic".into(),
        };
        let root = base.join(name);
        let data = DataDir::acquire(&root, &holder).unwrap();
        file(&root.join("orch.db"), DATABASE, 0o600);
        file(&root.join("generation"), GENERATION.as_bytes(), 0o600);
        directory(&root.join(STAGING));
        directory(&root.join(REPLACED));
        for name in ["blobs", "repos", "spool"] {
            directory(&root.join(REPLACED).join(name));
        }
        // Remove the startup scaffolding absent from the staged full payload.
        fs::remove_dir(root.join("blobs/tmp")).unwrap();
        fs::remove_dir(root.join("spool/finish")).unwrap();

        let scratch = root.join("archive-recovery");
        let input = scratch.join("input");
        for path in [
            scratch.clone(),
            input.clone(),
            input.join("blobs"),
            input.join("blobs/sha256"),
            input.join("repos"),
        ] {
            directory(&path);
        }
        let mut header = vec![0; 100];
        header[..16].copy_from_slice(b"SQLite format 3\0");
        header[60..64].copy_from_slice(&u32::try_from(SCHEMA_VERSION).unwrap().to_be_bytes());
        file(&input.join("orch.db"), &header, 0o600);
        let manifest = serde_json::to_vec(&serde_json::json!({
            "kind": "full",
            "schema_version": SCHEMA_VERSION,
            "files": [{"name": "orch.db", "size": header.len(), "sha256": digest(&header)}],
        }))
        .unwrap();
        file(&input.join("manifest.json"), &manifest, 0o600);

        let project = base.join("project");
        for path in [
            project.clone(),
            project.join(".orchestry"),
            project.join(".orchestry/workspaces"),
            project.join(".orchestry/workspaces/tsk_a"),
            project.join(".orchestry/workspaces/unrelated"),
        ] {
            directory(&path);
        }
        let data_home = base.join("home");
        directory(&data_home);
        directory(&data_home.join("projects"));

        let restore = Marker {
            format: 1,
            staging: "0123456789abcdef".repeat(2),
            replaced_at: "20260101T000000.000000000Z".into(),
            backup: "synthetic-archive".into(),
            manifest_sha256: digest(&manifest),
            destination_sha256: "12".repeat(32),
            lineage: "cd".repeat(16),
            generation: GENERATION.into(),
            confirmation: Confirmation::Typed,
            direction: Direction::Forward,
            database_sha256: digest(DATABASE),
            // The destination had no database.
            replaced: [false, false, false, true, true, true, false],
            staged: [true, false, false, true, true, true, true],
        };
        let marker = ArchiveMarker::new(restore, PROJECT, &"9a".repeat(32)).unwrap();
        let record = Record {
            format: 1,
            boot_id: BootId::try_from(BOOT.to_owned()).unwrap(),
            project_id: PROJECT.into(),
            archive_sha256: "9a".repeat(32),
            data_dir: place(&root),
            project_dir: place(&project),
            data_home: place(&data_home),
            projects: identity(&data_home.join("projects")),
            project_record: Expected::Absent,
            pointer: Expected::Absent,
            task_ids: vec!["tsk_a".into(), "tsk_b".into()],
            adoptions: BTreeMap::from([(
                "tsk_a".into(),
                identity(&project.join(".orchestry/workspaces/tsk_a")),
            )]),
        };
        let import = Self {
            _temp: temp,
            base,
            data,
            root,
            data_home,
            project,
            marker,
            record,
        };
        import.stand(&import.marker);
        import.save();
        import
    }

    pub(super) fn root(&self) -> PathBuf {
        self.root.clone()
    }

    pub(super) fn scratch(&self) -> PathBuf {
        self.root().join("archive-recovery")
    }

    pub(super) fn workspaces(&self) -> PathBuf {
        self.project.join(".orchestry/workspaces")
    }

    pub(super) fn record_entry(&self) -> PathBuf {
        let name = format!("{:x}", Sha256::digest(PROJECT.as_bytes()));
        self.data_home.join("projects").join(name)
    }

    pub(super) fn pointer_entry(&self) -> PathBuf {
        self.project.join(".orch-project")
    }

    /// Both discovery files as publication writes them.
    pub(super) fn publish(&self) {
        let mapping = format!("{}\n", self.root().to_str().unwrap());
        file(&self.record_entry(), mapping.as_bytes(), 0o600);
        file(
            &self.pointer_entry(),
            format!("{PROJECT}\n").as_bytes(),
            0o644,
        );
    }

    pub(super) fn stand(&self, marker: &ArchiveMarker) {
        file(&self.root().join(NAME), &marker.encode().unwrap(), 0o600);
    }

    fn retain_manifest(&self, manifest: &[u8]) {
        file(&self.scratch().join("input/manifest.json"), manifest, 0o600);
        let mut marker: serde_json::Value =
            serde_json::from_slice(&self.marker.encode().unwrap()).unwrap();
        marker["manifest_sha256"] = digest(manifest).into();
        self.stand(&ArchiveMarker::decode(&serde_json::to_vec(&marker).unwrap()).unwrap());
    }

    pub(super) fn save(&self) {
        let bytes = serde_json::to_vec(&self.record).unwrap();
        file(&self.scratch().join("record.json"), &bytes, 0o600);
    }

    /// What verification gives, having changed nothing below the fixture.
    #[track_caller]
    pub(super) fn run(&self, command: Command) -> std::result::Result<Verified, String> {
        self.run_with_boot(command, Ok(BOOT.to_owned()))
    }

    #[track_caller]
    fn run_with_boot(
        &self,
        command: Command,
        boot: io::Result<String>,
    ) -> std::result::Result<Verified, String> {
        let selection = Selection {
            data: &self.data,
            data_home: &self.data_home,
            project_dir: &self.project,
        };
        let before = snapshot(&self.base);
        let result = verify_with_boot(&selection, command, || BootId::from_current(boot));
        assert_eq!(snapshot(&self.base), before, "{command:?}");
        result
            .map(|verified| verified.expect("a standing marker"))
            .map_err(|error| error.to_string())
    }

    #[track_caller]
    pub(super) fn passes(&self, command: Command) -> Verified {
        self.run(command).unwrap()
    }

    #[track_caller]
    fn refuses(&self, command: Command, reason: &str) {
        let error = self.run(command).unwrap_err();
        assert!(error.contains(reason), "{command:?}: {error}");
    }

    #[track_caller]
    fn refuses_both(&self, reason: &str) {
        self.refuses(Command::Continue, reason);
        self.refuses(Command::Abandon, reason);
    }
}

#[test]
fn a_bound_import_is_verified_for_either_command_and_changes_nothing() {
    let import = Import::new();
    let onward = import.passes(Command::Continue);
    assert_eq!(onward.layout.route, Route::FinalCheck);
    assert_eq!(onward.layout.marker, import.marker);
    assert_eq!(onward.record, import.record);
    assert!(onward.drift.is_empty());
    let back = import.passes(Command::Abandon);
    assert!(matches!(back.layout.route, Route::TurnBack(_)));
    assert!(back.drift.is_empty());
}

#[test]
fn task_ids_roundtrip_verbatim_and_drive_adoption_without_a_sqlite_connection() {
    let mut import = Import::new();
    // The retained bytes contain a header and no SQLite pages or task table.
    assert_eq!(
        fs::metadata(import.scratch().join("input/orch.db"))
            .unwrap()
            .len(),
        100,
    );
    import.record.task_ids = vec!["Tsk_Z".into(), "tsk_a".into(), "tsk_b".into()];
    import.save();
    assert_eq!(
        import.passes(Command::Continue).record.task_ids,
        ["Tsk_Z", "tsk_a", "tsk_b"],
    );
    assert_eq!(
        import.passes(Command::Abandon).record.task_ids,
        ["Tsk_Z", "tsk_a", "tsk_b"],
    );
    directory(&import.workspaces().join("tsk_z"));
    import.refuses_both("aliases a task id");
}

pub(super) fn renumbered(path: &Path) -> Identity {
    let mut stat = nix::sys::stat::lstat(path).unwrap();
    stat.st_dev ^= 1;
    Identity::of(&stat)
}

#[test]
fn only_an_earlier_boot_allows_device_renumbering() {
    let mut import = Import::new();
    import.publish();
    import.record.project_record = Expected::Present(renumbered(&import.record_entry()));
    import.record.pointer = Expected::Present(renumbered(&import.pointer_entry()));
    import.save();
    import.refuses(Command::Continue, "the discovery entries drifted");
    assert_eq!(import.passes(Command::Abandon).drift, ALL);

    import.record.adoptions.insert(
        "tsk_a".into(),
        renumbered(&import.workspaces().join("tsk_a")),
    );
    import.save();
    import.refuses_both("the workspace adoptions are not the confirmed ones");

    import.record.data_dir.identity = renumbered(&import.root());
    import.record.project_dir.identity = renumbered(&import.project);
    import.record.data_home.identity = renumbered(&import.data_home);
    import.record.projects = renumbered(&import.data_home.join("projects"));
    import.save();
    import.refuses_both("the data directory is not the recorded one");

    import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
    import.save();
    for command in [Command::Continue, Command::Abandon] {
        assert!(import.passes(command).drift.is_empty());
    }
}

#[test]
fn an_earlier_boot_still_refuses_path_inode_and_bound_content_drift() {
    let mut import = Import::new();
    import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
    import.record.project_dir.path.push_str("-different");
    import.save();
    import.refuses_both("the project directory is not the recorded one");

    import.record.project_dir = place(&import.project);
    let mut stat = nix::sys::stat::lstat(&import.project).unwrap();
    stat.st_ino ^= 1;
    import.record.project_dir.identity = Identity::of(&stat);
    import.save();
    import.refuses_both("the project directory is not the recorded one");

    import.record.project_dir = place(&import.project);
    import.save();
    file(
        &import.root().join("orch.db"),
        b"changed installed bytes",
        0o600,
    );
    import.refuses_both("the installed database is not the staged one");
}

#[test]
fn an_unreadable_or_malformed_current_boot_id_refuses() {
    let import = Import::new();
    for command in [Command::Continue, Command::Abandon] {
        let error = import
            .run_with_boot(command, Ok("invalid".into()))
            .unwrap_err();
        assert!(
            error.contains("the current boot id is malformed"),
            "{error}"
        );
        let error = import
            .run_with_boot(
                command,
                Err(io::Error::from(io::ErrorKind::PermissionDenied)),
            )
            .unwrap_err();
        assert!(
            error.contains("the current boot id is unreadable or malformed"),
            "{error}"
        );
    }
}

#[test]
fn the_confirmation_boot_id_is_required_and_validated() {
    let import = Import::new();
    let mut record = serde_json::to_value(&import.record).unwrap();
    assert_eq!(record["boot_id"], BOOT);
    record["boot_id"] = serde_json::json!("01234567-89ab-4cde-8fab-0123456789ag");
    let path = import.scratch().join("record.json");
    file(&path, &serde_json::to_vec(&record).unwrap(), 0o600);
    import.refuses_both("it is not one recovery record");
    record.as_object_mut().unwrap().remove("boot_id");
    file(&path, &serde_json::to_vec(&record).unwrap(), 0o600);
    import.refuses_both("it is not one recovery record");
}

#[test]
fn without_a_standing_marker_nothing_is_verified() {
    let import = Import::new();
    fs::remove_file(import.root().join(NAME)).unwrap();
    // No record is needed, or read, where no import is unfinished.
    fs::remove_dir_all(import.scratch()).unwrap();
    let selection = Selection {
        data: &import.data,
        data_home: &import.data_home,
        project_dir: &import.project,
    };
    let before = snapshot(&import.base);
    for command in [Command::Continue, Command::Abandon] {
        assert!(verify(&selection, command).unwrap().is_none());
    }
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn a_record_bound_to_another_project_or_archive_is_refused() {
    let mut import = Import::new();
    import.record.project_id = "prj_test2".into();
    import.save();
    import.refuses_both("the recovery record names another project");

    let mut import = Import::new();
    import.record.archive_sha256 = "0".repeat(64);
    import.save();
    import.refuses_both("the recovery record names another archive");
}

#[test]
fn a_missing_unsafe_or_unreadable_recovery_record_is_refused() {
    let import = Import::new();
    let path = import.scratch().join("record.json");
    let whole: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let mut newer = whole.clone();
    newer["format"] = 2.into();
    let mut unknown = whole.clone();
    unknown["synthetic"] = true.into();
    let mut unbound = whole;
    unbound.as_object_mut().unwrap().remove("adoptions");
    for (bytes, reason) in [
        (b"{".to_vec(), "it is not one recovery record"),
        (
            serde_json::to_vec(&unknown).unwrap(),
            "it is not one recovery record",
        ),
        (
            serde_json::to_vec(&unbound).unwrap(),
            "it is not one recovery record",
        ),
        (
            serde_json::to_vec(&newer).unwrap(),
            "the recovery record's format is not known",
        ),
    ] {
        file(&path, &bytes, 0o600);
        import.refuses_both(reason);
    }

    import.save();
    fs::set_permissions(import.scratch(), fs::Permissions::from_mode(0o750)).unwrap();
    import.refuses_both("archive-recovery is not this user's private directory");
    fs::set_permissions(import.scratch(), fs::Permissions::from_mode(0o700)).unwrap();

    let aside = import.base.join("aside");
    fs::rename(&path, &aside).unwrap();
    import.refuses_both("the recovery record is missing");
    symlink(&aside, &path).unwrap();
    assert!(import.run(Command::Continue).is_err());
    fs::remove_file(&path).unwrap();
    fs::rename(&aside, &path).unwrap();

    fs::rename(import.scratch(), &aside).unwrap();
    import.refuses_both("the recovery record is missing");
    symlink(&aside, import.scratch()).unwrap();
    assert!(import.run(Command::Continue).is_err());
}

#[test]
fn another_destination_than_the_recorded_one_is_refused() {
    let mut import = Import::new();
    let other = import.base.join("other");
    directory(&other);
    let recorded = std::mem::replace(&mut import.project, other);
    import.refuses_both("the project directory is not the recorded one");
    import.project = recorded;

    let home = std::mem::replace(&mut import.data_home, import.base.join("other"));
    import.refuses_both("the data home is not the recorded one");
    import.data_home = home;

    let data = import.record.data_dir.clone();
    import.record.data_dir.path = import.base.join("other").to_str().unwrap().to_owned();
    import.save();
    import.refuses_both("the data directory is not the recorded one");
    import.record.data_dir = data.clone();
    import.record.data_dir.identity = identity(&import.base);
    import.save();
    import.refuses_both("the data directory is not the recorded one");

    // The record names what the path holds now, but the lock is on another.
    let mut import = Import::new();
    let locked = import.base.join("locked");
    fs::rename(import.root(), &locked).unwrap();
    directory(&import.root());
    import.record.data_dir = place(&import.root());
    import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
    let bytes = serde_json::to_vec(&import.record).unwrap();
    file(&locked.join("archive-recovery/record.json"), &bytes, 0o600);
    import.refuses_both("the data directory is not the recorded one");
}

#[test]
fn a_replaced_or_exposed_parent_is_refused() {
    for (path, reason) in [
        ("project", "the project directory is not the recorded one"),
        ("home", "the data home is not the recorded one"),
        ("home/projects", "the record parent is not the recorded one"),
    ] {
        let import = Import::new();
        let parent = import.base.join(path);
        fs::rename(&parent, import.base.join("aside")).unwrap();
        directory(&parent);
        if path == "home" {
            directory(&parent.join("projects"));
        }
        import.refuses_both(reason);
    }
    for (path, reason) in [
        ("home", "the data home is not private"),
        ("home/projects", "the record parent is not private"),
    ] {
        let import = Import::new();
        fs::set_permissions(import.base.join(path), fs::Permissions::from_mode(0o750)).unwrap();
        import.refuses_both(reason);
    }
}

#[test]
fn a_retained_input_other_than_the_verified_one_is_refused() {
    type Change = fn(&Path);
    let cases: [(Change, &str); 4] = [
        (
            |input| fs::remove_dir_all(input).unwrap(),
            "the retained input is missing",
        ),
        (
            |input| {
                let path = input.join("manifest.json");
                let mut bytes = fs::read(&path).unwrap();
                bytes.push(b' ');
                fs::write(path, bytes).unwrap();
            },
            "the retained input's manifest is not the marker's",
        ),
        (
            |input| {
                let path = input.join("orch.db");
                let mut bytes = fs::read(&path).unwrap();
                bytes[99] = 1;
                fs::write(path, bytes).unwrap();
            },
            "the retained input does not match its manifest",
        ),
        (
            |input| file(&input.join("unknown"), b"", 0o600),
            "the retained input does not match its manifest",
        ),
    ];
    for (change, reason) in cases {
        let import = Import::new();
        change(&import.scratch().join("input"));
        import.refuses_both(reason);
    }
}

#[test]
fn retained_input_refuses_linked_manifest_and_payload_even_with_matching_bytes() {
    for name in ["manifest.json", "orch.db"] {
        let import = Import::new();
        let path = import.scratch().join("input").join(name);
        let outside = import.base.join("outside");
        fs::rename(&path, &outside).unwrap();
        symlink(&outside, &path).unwrap();
        for command in [Command::Continue, Command::Abandon] {
            assert!(import.run(command).is_err(), "{name}: {command:?}");
        }
        fs::remove_file(&path).unwrap();
        fs::hard_link(&outside, &path).unwrap();
        for command in [Command::Continue, Command::Abandon] {
            assert!(import.run(command).is_err(), "{name}: {command:?}");
        }
    }
}

#[test]
fn retained_database_header_must_match_the_digest_bound_schema() {
    let import = Import::new();
    let input = import.scratch().join("input");
    let path = input.join("orch.db");
    let mut header = fs::read(&path).unwrap();
    header[60..64].copy_from_slice(&0_u32.to_be_bytes());
    file(&path, &header, 0o600);
    let manifest = serde_json::to_vec(&serde_json::json!({
        "kind": "full",
        "schema_version": SCHEMA_VERSION,
        "files": [{"name": "orch.db", "size": header.len(), "sha256": digest(&header)}],
    }))
    .unwrap();
    import.retain_manifest(&manifest);
    import.refuses_both("the retained input does not match its manifest");
}

#[test]
fn retained_blob_is_checked_without_following_a_shard_link() {
    let import = Import::new();
    let input = import.scratch().join("input");
    let header = fs::read(input.join("orch.db")).unwrap();
    let blob = b"synthetic retained blob";
    let hash = digest(blob);
    let first = format!("blobs/sha256/{}", &hash[..2]);
    let second = format!("{first}/{}", &hash[2..4]);
    let leaf = format!("{second}/{hash}");
    directory(&input.join(&first));
    directory(&input.join(&second));
    file(&input.join(&leaf), blob, 0o600);
    let live = import.root();
    directory(&live.join(&first));
    directory(&live.join(&second));
    file(&live.join(&leaf), blob, 0o600);
    let manifest = serde_json::to_vec(&serde_json::json!({
        "kind": "full",
        "schema_version": SCHEMA_VERSION,
        "files": [
            {"name": "orch.db", "size": header.len(), "sha256": digest(&header)},
            {"name": leaf, "size": blob.len(), "sha256": hash},
        ],
    }))
    .unwrap();
    import.retain_manifest(&manifest);
    import.passes(Command::Continue);
    file(&input.join(&leaf), b"different retained blob", 0o600);
    import.refuses_both("the retained input does not match its manifest");
    file(&input.join(&leaf), blob, 0o600);
    let outside = import.base.join("outside-shard");
    fs::rename(input.join(&second), &outside).unwrap();
    symlink(&outside, input.join(&second)).unwrap();
    for command in [Command::Continue, Command::Abandon] {
        assert!(import.run(command).is_err(), "{command:?}");
    }
}

#[test]
fn an_installed_database_or_generation_other_than_the_markers_is_refused() {
    let import = Import::new();
    let database = import.root().join("orch.db");
    let generation = import.root().join("generation");
    file(&database, b"synthetic other database", 0o600);
    import.refuses_both("the installed database is not the staged one");
    file(&database, DATABASE, 0o600);
    file(&generation, "z".repeat(21).as_bytes(), 0o600);
    import.refuses_both("the installed generation is not the marker's");
}

#[test]
fn only_an_installed_member_is_held_to_the_marker() {
    let import = Import::new();
    let staged = import.root().join(STAGING);
    let database = import.root().join("orch.db");
    let generation = import.root().join("generation");
    fs::rename(&generation, staged.join("generation")).unwrap();
    assert!(matches!(
        import.passes(Command::Continue).layout.route,
        Route::MoveForward(_)
    ));
    file(&database, b"synthetic other database", 0o600);
    import.refuses_both("the installed database is not the staged one");

    // Still in staging, it is not the installed database. The members that move
    // in after it are back in staging too, as R138's order has it.
    for name in ["blobs", "repos", "spool"] {
        fs::rename(import.root().join(name), staged.join(name)).unwrap();
    }
    fs::rename(&database, staged.join("orch.db")).unwrap();
    import.passes(Command::Continue);
    import.passes(Command::Abandon);
}

#[test]
fn scratch_stream_stops_after_the_fixed_names_and_first_excess() {
    let pulls = Cell::new(0);
    let entries = [".", ".."]
        .into_iter()
        .chain(super::MEMBERS.iter().map(|member| member.name))
        .chain(["unexpected", "must not read"]);
    let names = bounded_names(
        entries.map(|name| {
            assert_ne!(name, "must not read");
            pulls.set(pulls.get() + 1);
            Ok(name)
        }),
        |name| OsStr::new(*name),
    )
    .unwrap();
    assert_eq!(names.len(), super::MEMBERS.len() + 1);
    assert_eq!(pulls.get(), names.len() + 2);
    assert!(names.iter().any(|name| name == "unexpected"));
}

#[test]
fn scratch_stream_preserves_io_errors_and_refuses_duplicate_names() {
    let error = bounded_names(
        [
            Ok("orch.db"),
            Err(io::Error::from_raw_os_error(nix::libc::EIO)),
        ]
        .into_iter(),
        |name| OsStr::new(*name),
    )
    .unwrap_err();
    assert!(
        matches!(error, super::ConfinedError::Io(error) if error.raw_os_error() == Some(nix::libc::EIO))
    );

    let error = bounded_names(
        ["orch.db", "orch.db", "must not read"]
            .into_iter()
            .map(|name| {
                assert_ne!(name, "must not read");
                Ok(name)
            }),
        |name| OsStr::new(*name),
    )
    .unwrap_err();
    assert!(
        matches!(error, super::ConfinedError::Io(error) if error.kind() == io::ErrorKind::InvalidData)
    );
}

#[test]
fn admission_refuses_unexpected_and_oversized_scratch_without_changes() {
    for (parent, label, extras) in [(STAGING, "staging", 1), (REPLACED, "pre-restore", 64)] {
        let import = Import::new();
        let scratch = import.root().join(parent);
        for index in 0..extras {
            let extra = scratch.join(format!("unexpected-{index}"));
            file(&extra, b"extra", 0o600);
        }
        import.refuses_both(&format!("unexpected name in {label}:"));
    }
}

#[test]
fn an_ended_abandonment_has_no_installed_member_to_check() {
    let import = Import::new();
    for name in ["orch.db", "generation"] {
        fs::remove_file(import.root().join(name)).unwrap();
    }
    for name in ["blobs", "repos", "spool"] {
        fs::remove_dir(import.root().join(REPLACED).join(name)).unwrap();
    }
    // At the end of abandonment the remaining staging contents are unread.
    let leftover = import.root().join(STAGING).join("leftover");
    file(&leftover, b"extra", 0o600);
    import.stand(&import.marker.back().unwrap());
    let verified = import.passes(Command::Abandon);
    assert_eq!(verified.layout.route, Route::CleanUpBack);
}

#[test]
fn workspace_adoptions_must_be_the_confirmed_ones() {
    const CHANGED: &str = "the workspace adoptions are not the confirmed ones";
    const ALIAS: &str = "aliases a task id";

    let import = Import::new();
    let adopted = import.workspaces().join("tsk_a");
    let other = import.workspaces().join("tsk_b");
    directory(&import.workspaces().join("another_unrelated"));
    import.passes(Command::Continue);

    directory(&other);
    import.refuses_both(CHANGED);
    fs::remove_dir(&other).unwrap();
    directory(&import.workspaces().join("TSK_B"));
    import.refuses_both(ALIAS);
    fs::remove_dir(import.workspaces().join("TSK_B")).unwrap();

    fs::rename(&adopted, import.base.join("aside")).unwrap();
    import.refuses_both(CHANGED);
    // The same name over another directory is not what was confirmed.
    directory(&adopted);
    import.refuses_both(CHANGED);
    fs::rename(&adopted, import.workspaces().join("Tsk_a")).unwrap();
    import.refuses_both(ALIAS);

    fs::remove_dir_all(import.workspaces()).unwrap();
    import.refuses_both(CHANGED);
    symlink(&import.base, import.workspaces()).unwrap();
    assert!(import.run(Command::Continue).is_err());

    // A project with no `.orchestry/` has no workspace to adopt.
    let mut import = Import::new();
    fs::remove_dir_all(import.project.join(".orchestry")).unwrap();
    import.refuses_both(CHANGED);
    import.record.adoptions.clear();
    import.save();
    import.passes(Command::Continue);

    let mut import = Import::new();
    import.record.task_ids.push("TSK_A".into());
    import.save();
    import.refuses_both("two task ids differ only in ASCII case");
}

/// `--continue` refuses the drift of `names`; `--abandon` passes it over before
/// the discovery transition, under `forward` and under `back`.
#[track_caller]
fn assert_drift(import: &Import, names: &[&str]) {
    let reason = format!("the discovery entries drifted: {}", names.join(", "));
    import.stand(&import.marker);
    import.refuses(Command::Continue, &reason);
    assert_eq!(import.passes(Command::Abandon).drift, names);
    import.stand(&import.marker.back().unwrap());
    assert_eq!(import.passes(Command::Abandon).drift, names);
    import.stand(&import.marker.discovery().unwrap());
    import.refuses(Command::Continue, &reason);
    import.refuses(Command::Abandon, "use --continue");
}

#[test]
fn an_entry_that_was_absent_and_is_not_this_imports_write_is_drift() {
    type Change = fn(&Path);
    let changes: [Change; 4] = [
        |path| file(path, b"prj_other\n", 0o644),
        |path| symlink("missing", path).unwrap(),
        directory,
        |path| file(path, b"", 0o644),
    ];
    for change in changes {
        let import = Import::new();
        change(&import.pointer_entry());
        assert_drift(&import, &ALL[1..]);
    }
    let import = Import::new();
    import.publish();
    assert_drift(&import, ALL);
}

#[test]
fn a_preflighted_entry_that_is_gone_or_changed_is_drift() {
    type Change = fn(&Path);
    let changes: [Change; 4] = [
        |path| fs::remove_file(path).unwrap(),
        // The same file with other bytes.
        |path| fs::write(path, b"prj_other\n").unwrap(),
        // Another file with the same bytes.
        |path| {
            let bytes = fs::read(path).unwrap();
            let aside = path.with_extension("aside");
            fs::rename(path, aside).unwrap();
            file(path, &bytes, 0o644);
        },
        |path| fs::hard_link(path, path.with_extension("linked")).unwrap(),
    ];
    for change in changes {
        let mut import = Import::new();
        import.publish();
        import.record.project_record = Expected::Present(identity(&import.record_entry()));
        import.record.pointer = Expected::Present(identity(&import.pointer_entry()));
        import.save();
        for marker in [import.marker.clone(), import.marker.discovery().unwrap()] {
            import.stand(&marker);
            assert!(import.passes(Command::Continue).drift.is_empty());
        }
        change(&import.pointer_entry());
        assert_drift(&import, &ALL[1..]);
    }
}

#[test]
fn an_absent_entry_may_stay_absent_only_where_a_step_can_leave_it_so() {
    let import = Import::new();
    let discovery = import.marker.discovery().unwrap();
    import.stand(&discovery);
    import.passes(Command::Continue);

    // Staging goes only after both entries are published and synced.
    fs::remove_dir(import.root().join(STAGING)).unwrap();
    import.refuses(
        Command::Continue,
        "the discovery entries drifted: project record, project pointer",
    );
    // No other marker has begun to publish.
    import.stand(&import.marker);
    import.passes(Command::Continue);
}

#[test]
fn this_imports_own_write_is_recognised_under_the_discovery_marker_alone() {
    let mut import = Import::new();
    import.publish();
    import.record.project_record = Expected::Staged(identity(&import.record_entry()));
    import.record.pointer = Expected::Staged(identity(&import.pointer_entry()));
    import.save();
    let discovery = import.marker.discovery().unwrap();
    import.stand(&discovery);
    assert!(import.passes(Command::Continue).drift.is_empty());
    fs::remove_dir(import.root().join(STAGING)).unwrap();
    assert!(import.passes(Command::Continue).drift.is_empty());

    // The same bytes and mode in another file are not this import's write.
    for (entry, mode, reason) in [
        (import.record_entry(), 0o600, "drifted: project record"),
        (import.pointer_entry(), 0o644, "drifted: project pointer"),
    ] {
        let aside = import.base.join("aside");
        let bytes = fs::read(&entry).unwrap();
        fs::rename(&entry, &aside).unwrap();
        file(&entry, &bytes, mode);
        import.refuses(Command::Continue, reason);
        fs::rename(&aside, &entry).unwrap();
    }
    assert!(import.passes(Command::Continue).drift.is_empty());

    // Nothing was this import's to write before the transition.
    import.stand(&import.marker);
    import.refuses(
        Command::Continue,
        "the discovery entries drifted: project record, project pointer",
    );

    import.stand(&discovery);
    fs::set_permissions(import.record_entry(), fs::Permissions::from_mode(0o640)).unwrap();
    import.refuses(Command::Continue, "drifted: project record");
}

#[test]
fn a_pointer_written_before_its_record_is_drift() {
    let mut import = Import::new();
    directory(&import.base.join("aside"));
    import.publish();
    import.record.project_record = Expected::Staged(identity(&import.record_entry()));
    import.record.pointer = Expected::Staged(identity(&import.pointer_entry()));
    import.save();
    import.stand(&import.marker.discovery().unwrap());
    // Publication stopped after the record: a step can leave the pointer absent.
    let pointer = import.base.join("aside/pointer");
    fs::rename(import.pointer_entry(), &pointer).unwrap();
    import.passes(Command::Continue);

    fs::rename(&pointer, import.pointer_entry()).unwrap();
    fs::remove_file(import.record_entry()).unwrap();
    import.refuses(Command::Continue, "drifted: project pointer");
}

#[test]
fn the_discovery_exception_excuses_no_other_drift() {
    let import = Import::new();
    file(&import.pointer_entry(), b"prj_other\n", 0o644);
    assert_eq!(import.passes(Command::Abandon).drift, &ALL[1..]);

    file(&import.root().join("orch.db"), b"synthetic", 0o600);
    import.refuses_both("the installed database is not the staged one");
    file(&import.root().join("orch.db"), DATABASE, 0o600);
    directory(&import.workspaces().join("tsk_b"));
    import.refuses_both("the workspace adoptions are not the confirmed ones");
    fs::remove_dir(import.workspaces().join("tsk_b")).unwrap();
    fs::set_permissions(
        import.data_home.join("projects"),
        fs::Permissions::from_mode(0o750),
    )
    .unwrap();
    import.refuses_both("the record parent is not private");
}
