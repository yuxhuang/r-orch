use super::*;
use std::fs::{self, Permissions};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

#[derive(Debug, PartialEq, Eq)]
struct Entry {
    path: PathBuf,
    identity: (u64, u64),
    ownership: (u32, u32, u32),
    modified: (i64, i64),
    changed: (i64, i64),
    bytes: Vec<u8>,
}

fn snapshot(root: &Path) -> Vec<Entry> {
    fn collect(path: &Path, entries: &mut Vec<Entry>) {
        let metadata = fs::symlink_metadata(path).unwrap();
        let bytes = if metadata.is_symlink() {
            fs::read_link(path).unwrap().into_os_string().into_vec()
        } else if metadata.is_file() {
            fs::read(path).unwrap()
        } else {
            Vec::new()
        };
        entries.push(Entry {
            path: path.to_owned(),
            identity: (metadata.dev(), metadata.ino()),
            ownership: (metadata.uid(), metadata.gid(), metadata.mode()),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
            bytes,
        });
        if metadata.is_dir() {
            for child in fs::read_dir(path).unwrap() {
                collect(&child.unwrap().path(), entries);
            }
        }
    }
    let mut entries = Vec::new();
    collect(root, &mut entries);
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    entries
}

fn private(path: &Path) {
    fs::create_dir(path).expect("create synthetic directory");
    fs::set_permissions(path, Permissions::from_mode(0o700))
        .expect("make synthetic directory private");
}

fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().expect("create isolated fixture root");
    let project = temp.path().join("invented");
    let home = temp.path().join("data-home");
    private(&project);
    (temp, project, home)
}

fn prepare_in(
    temp: &tempfile::TempDir,
    project: &Path,
    home: &Path,
    override_dir: Option<&Path>,
) -> Result<(), DataDirError> {
    // Start each scan inside this fixture. Host ancestors are outside the
    // invented layout and may already exceed the scan budget.
    super::prepare(project, home, override_dir, temp.path())
}

#[test]
fn fresh_and_matching_pointer_stop_at_ownership_boundary() {
    let (temp, project, home) = fixture();
    let reason = "durable project ownership is required before publication";
    let before = snapshot(temp.path());
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(error.to_string().contains(reason));
    assert_eq!(snapshot(temp.path()), before);

    let pointer = project.join(".orch-project");
    let content = format!("{}\n", default_name_from_canonical(&project));
    fs::write(&pointer, &content).unwrap();
    let before = snapshot(temp.path());
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(error.to_string().contains(reason));
    assert_eq!(snapshot(temp.path()), before);
}

#[test]
fn two_projects_with_separate_homes_cannot_publish_a_shared_override() {
    let (temp, first, first_home) = fixture();
    let second = temp.path().join("second-invented");
    let second_home = temp.path().join("second-home");
    let destination = temp.path().join("shared-destination");
    private(&second);
    private(&destination);
    for (project, home) in [(&first, &first_home), (&second, &second_home)] {
        let error = prepare_in(&temp, project, home, Some(&destination)).unwrap_err();
        assert!(error.to_string().contains("durable project ownership"));
        assert!(!home.exists());
        assert_eq!(fs::read_dir(project).unwrap().count(), 0);
    }
    assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
}

#[test]
fn overlapping_and_aliased_missing_tails_refuse_read_only() {
    let (temp, project, home) = fixture();
    let direct = project.join(".orchestry/absent");
    let alias = temp.path().join("alias");
    symlink(&project, &alias).unwrap();
    let overlap = "data location must be disjoint from the project";
    let error = prepare_in(&temp, &project, &direct, None).unwrap_err();
    assert!(error.to_string().contains(overlap));
    let error = prepare_in(&temp, &project, &home, Some(&direct)).unwrap_err();
    assert!(error.to_string().contains(overlap));
    let error = prepare_in(&temp, &project, &home, Some(temp.path())).unwrap_err();
    assert!(error.to_string().contains(overlap));
    let error = prepare_in(&temp, &project, &home, Some(&alias.join("missing"))).unwrap_err();
    assert!(!error.to_string().contains("durable project ownership"));
    assert_eq!(fs::read_dir(&project).unwrap().count(), 0);
    assert!(!home.exists());
}

#[test]
fn recorded_destination_is_checked_before_boundary() {
    let (temp, project, home) = fixture();
    private(&home);
    let records = home.join("projects");
    private(&records);
    let id = default_name_from_canonical(&project);
    let record = records.join(format!("{:x}", Sha256::digest(id.as_bytes())));
    let content = format!("{}\n", project.join("missing").display());
    fs::write(&record, &content).unwrap();
    fs::set_permissions(&record, Permissions::from_mode(0o600)).unwrap();
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("data location must be disjoint from the project")
    );
    assert_eq!(fs::read_to_string(record).unwrap(), content);
    assert_eq!(fs::read_dir(project).unwrap().count(), 0);
}

#[test]
fn planted_pointer_and_permissive_lock_leave_entries_unchanged() {
    let (temp, project, home) = fixture();
    let other = temp.path().join("destination");
    private(&other);
    let lock = other.join("orch.lock");
    fs::write(&lock, b"canary").unwrap();
    fs::set_permissions(&lock, Permissions::from_mode(0o644)).unwrap();
    let before = snapshot(temp.path());
    assert!(matches!(
        prepare_in(&temp, &project, &home, Some(&other)),
        Err(DataDirError::Permissions)
    ));
    assert_eq!(snapshot(temp.path()), before);
    assert_eq!(fs::read_dir(&project).unwrap().count(), 0);
    assert!(!home.exists());

    let pointer = project.join(".orch-project");
    symlink(&lock, &pointer).unwrap();
    let before = snapshot(temp.path());
    assert!(matches!(
        prepare_in(&temp, &project, &home, Some(&other)),
        Err(DataDirError::Confined(_))
    ));
    assert_eq!(snapshot(temp.path()), before);
    assert_eq!(fs::read_link(pointer).unwrap(), lock);
    assert_eq!(fs::read(&lock).unwrap(), b"canary");
    assert_eq!(
        fs::metadata(lock).unwrap().permissions().mode() & 0o777,
        0o644
    );
}

#[test]
fn invalid_pointer_bytes_and_unrecordable_paths_leave_snapshots_unchanged() {
    let (temp, project, home) = fixture();
    let pointer = project.join(".orch-project");
    for bytes in [
        b"../invented\n".as_slice(),
        b"id\0\n",
        b"id\nother\n",
        &[b'a'; 65],
    ] {
        fs::write(&pointer, bytes).unwrap();
        let before = snapshot(temp.path());
        let error = prepare_in(&temp, &project, &home, None).unwrap_err();
        assert!(
            error.to_string().contains("invalid project pointer")
                || error.to_string().contains("project id must be")
        );
        assert_eq!(snapshot(temp.path()), before);
    }
    fs::write(
        &pointer,
        format!("{}\n", default_name_from_canonical(&project)),
    )
    .unwrap();
    let before = snapshot(temp.path());
    for invalid in [PathBuf::from("relative"), temp.path().join("line\nbreak")] {
        let error = prepare_in(&temp, &project, &home, Some(&invalid)).unwrap_err();
        assert!(!error.to_string().contains("durable project ownership"));
        assert_eq!(snapshot(temp.path()), before);
    }
}

#[test]
fn nul_is_refused_in_each_supplied_path_even_after_a_missing_prefix() {
    let (temp, project, home) = fixture();
    let destination = temp.path().join("destination");
    private(&destination);
    let invalid = home.join("absent").join("tail\0name");
    let before = snapshot(temp.path());
    let error = prepare_in(&temp, &project, &home, Some(&destination)).unwrap_err();
    assert!(error.to_string().contains("durable project ownership"));
    for (root, data_home, override_dir) in [
        (invalid.as_path(), home.as_path(), destination.as_path()),
        (&project, &invalid, &destination),
        (&project, &home, &invalid),
    ] {
        let error = prepare_in(&temp, root, data_home, Some(override_dir)).unwrap_err();
        assert!(
            matches!(error, DataDirError::InvalidLocation(ref reason) if reason.contains("path contains a NUL byte")),
            "{error}"
        );
        assert_eq!(snapshot(temp.path()), before);
    }
}

#[test]
fn a_replaced_name_does_not_match_the_admitted_directory_identity() {
    let (temp, project, _home) = fixture();
    let original = ConfinedDir::open(&project).unwrap();
    let expected = stat(&original).unwrap();
    fs::rename(&project, temp.path().join("moved")).unwrap();
    private(&project);
    let replacement = ConfinedDir::open(&project).unwrap();
    let before = snapshot(temp.path());
    assert!(
        check_identity(&project, &expected, &replacement)
            .unwrap_err()
            .to_string()
            .contains("directory changed during admission")
    );
    assert_eq!(snapshot(temp.path()), before);
}

#[test]
fn template_checks_raw_suffix_and_keeps_scanning_for_ambiguity() {
    let (temp, project, home) = fixture();
    let state = project.join(".orchestry");
    private(&state);
    let templates = state.join("templates");
    private(&templates);
    fs::write(
        templates.join(std::ffi::OsString::from_vec(b"\xff.md".to_vec())),
        b"invented",
    )
    .unwrap();
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(error.to_string().contains("orch import --dry-run"));

    symlink("missing", templates.join("ambiguous.md")).unwrap();
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(error.to_string().contains("unexpected type"));
    assert!(!home.exists());
}

#[test]
fn traversal_caps_all_entries_and_refuses_missing_listed_template() {
    let (_temp, project, _home) = fixture();
    for index in 0..MAX_DIRECTORY_ENTRIES {
        fs::write(project.join(index.to_string()), b"").unwrap();
    }
    let open = || ConfinedDir::open(&project).unwrap();
    assert!(!has_template(&open()).unwrap());
    fs::write(project.join("overflow"), b"").unwrap();
    assert!(
        has_template(&open())
            .unwrap_err()
            .to_string()
            .contains("too many entries")
    );
    assert!(check_legacy_entry(&open(), "vanished.md".as_ref(), SFlag::S_IFREG, true).is_err());
}

#[test]
fn prepare_caps_parent_scans_even_when_the_exact_name_exists() {
    let (temp, project, home) = fixture();
    let state = project.join(".orchestry");
    private(&state);
    private(&state.join("templates"));
    for index in 0..1023 {
        fs::write(state.join(index.to_string()), b"invented").unwrap();
    }

    let before = snapshot(temp.path());
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(error.to_string().contains("durable project ownership"));
    assert_eq!(snapshot(temp.path()), before);

    fs::write(state.join("overflow"), b"invented").unwrap();
    let before = snapshot(temp.path());
    let error = prepare_in(&temp, &project, &home, None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("too many entries in directory scan")
    );
    assert_eq!(snapshot(temp.path()), before);
}
