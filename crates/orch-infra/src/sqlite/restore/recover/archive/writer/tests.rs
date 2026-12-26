//! Invented data only, on the reader's fixture. No process is started and no
//! database is opened.
use super::{
    super::{
        Command,
        record::{self, BootId, Expected, Record},
        tests::{BOOT, Import, PRIOR_BOOT, PROJECT, directory, file, identity, place, renumbered},
    },
    Import as Source, Selection, Staged, Step, confirm_at, create_scratch, rebind_at,
};
use crate::{
    data_dir::stopped::tests::snapshot,
    sqlite::{
        Result,
        restore::{marker::NAME, recover::refused},
    },
};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    os::{
        fd::BorrowedFd,
        unix::fs::{MetadataExt, PermissionsExt, symlink},
    },
    path::Path,
};

fn archive_digest() -> String {
    "9a".repeat(32)
}

fn ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// The reader's fixture as it is before the first marker: the retained input
/// and no record.
fn unconfirmed() -> Import {
    unconfirmed_with_data_name("data")
}

fn unconfirmed_with_data_name(name: &str) -> Import {
    let import = Import::with_data_name(name);
    fs::remove_file(import.root().join(NAME)).unwrap();
    fs::remove_file(record_path(&import)).unwrap();
    import
}

fn record_path(import: &Import) -> std::path::PathBuf {
    import.scratch().join("record.json")
}

fn selection(import: &Import) -> Selection<'_> {
    Selection {
        data: &import.data,
        data_home: &import.data_home,
        project_dir: &import.project,
    }
}

struct Run {
    result: std::result::Result<Record, String>,
    /// The names shown, once consent was asked.
    shown: Option<Vec<String>>,
}

impl Run {
    #[track_caller]
    fn refused(&self, reason: &str) {
        let error = self.result.as_ref().unwrap_err();
        assert!(error.contains(reason), "{error}");
    }
}

/// One confirmation in the current boot, with `meanwhile` done while the owner
/// is asked.
fn confirm_with(
    import: &Import,
    task_ids: &[String],
    meanwhile: impl FnOnce() -> Result<()>,
) -> Run {
    let archive = archive_digest();
    let mut shown = None;
    let result = confirm_at(
        &selection(import),
        &Source {
            project_id: PROJECT,
            archive_sha256: &archive,
            task_ids,
        },
        || BootId::from_current(Ok(BOOT.to_owned())),
        |names| {
            shown = Some(ids(names));
            meanwhile()
        },
        &mut |_| Ok(()),
    )
    .map_err(|error| error.to_string());
    Run { result, shown }
}

fn confirm(import: &Import) -> Run {
    confirm_with(import, &ids(&["tsk_a", "tsk_b"]), || Ok(()))
}

fn rebind(import: &Import, staged: &Staged<'_>, boot: &str) -> std::result::Result<Record, String> {
    rebind_at(
        &selection(import),
        staged,
        || BootId::from_current(Ok(boot.to_owned())),
        &mut |_| Ok(()),
    )
    .map_err(|error| error.to_string())
}

/// What stands in the record's file, held to the writer's shape.
#[track_caller]
fn written(import: &Import) -> Record {
    read_written(&record_path(import))
}

#[track_caller]
fn read_written(path: &Path) -> Record {
    let metadata = fs::symlink_metadata(path).unwrap();
    assert!(metadata.is_file());
    assert_eq!(metadata.mode() & 0o7777, 0o600);
    assert_eq!(metadata.nlink(), 1);
    let bytes = fs::read(path).unwrap();
    assert_eq!(bytes.first(), Some(&b'{'));
    serde_json::from_slice(&bytes).unwrap()
}

/// The names in the scratch directory.
fn scratch_names(import: &Import) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(import.scratch())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[track_caller]
fn unpublished_record(import: &Import) -> Record {
    let names = scratch_names(import);
    let mut temps = names
        .iter()
        .filter(|name| name.starts_with("record.json.tmp-"));
    let temporary = temps.next().expect("one unpublished record");
    assert!(super::marker::is_hex(
        temporary.strip_prefix("record.json.tmp-").unwrap(),
        32,
    ));
    let mut expected = vec!["input"];
    if record_path(import).exists() {
        expected.push("record.json");
    }
    expected.push(temporary.as_str());
    assert_eq!(names, expected);
    read_written(&import.scratch().join(temporary))
}

#[test]
fn the_record_holds_the_confirmed_snapshot_and_the_reader_accepts_it() {
    let import = unconfirmed();
    // Neither sorted nor lower case: the order and the spelling are kept.
    let task_ids = ids(&["tsk_b", "Tsk_Z", "tsk_a"]);
    let run = confirm_with(&import, &task_ids, || Ok(()));
    let record = run.result.unwrap();
    assert_eq!(run.shown, Some(ids(&["tsk_a"])));
    let root = import.root();
    let expected = Record {
        format: 1,
        boot_id: BootId::try_from(BOOT.to_owned()).unwrap(),
        project_id: PROJECT.into(),
        archive_sha256: archive_digest(),
        data_dir: place(&root),
        project_dir: place(&import.project),
        data_home: place(&import.data_home),
        projects: identity(&import.data_home.join("projects")),
        project_record: Expected::Absent,
        pointer: Expected::Absent,
        task_ids,
        adoptions: BTreeMap::from([("tsk_a".into(), identity(&import.workspaces().join("tsk_a")))]),
    };
    assert_eq!(record, expected);
    assert_eq!(written(&import), expected);
    let object: serde_json::Value =
        serde_json::from_slice(&fs::read(record_path(&import)).unwrap()).unwrap();
    // The order of the keys is serde_json's feature choice, not the format's.
    let mut keys: Vec<_> = object.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "adoptions",
            "archive_sha256",
            "boot_id",
            "data_dir",
            "data_home",
            "format",
            "pointer",
            "project_dir",
            "project_id",
            "project_record",
            "projects",
            "task_ids",
        ],
    );
    assert_eq!(scratch_names(&import), ["input", "record.json"]);

    import.stand(&import.marker);
    for command in [Command::Continue, Command::Abandon] {
        assert_eq!(import.passes(command).record, expected);
    }
}

#[test]
fn the_scratch_is_made_private_and_only_once() {
    let import = unconfirmed();
    fs::remove_dir_all(import.scratch()).unwrap();
    create_scratch(&import.data).unwrap();
    let metadata = fs::symlink_metadata(import.scratch()).unwrap();
    assert!(metadata.is_dir());
    assert_eq!(metadata.mode() & 0o7777, 0o700);

    // Another attempt takes over nothing that stands there.
    file(&import.scratch().join("kept"), b"kept", 0o600);
    let before = snapshot(&import.base);
    assert!(create_scratch(&import.data).is_err());
    assert_eq!(snapshot(&import.base), before);

    fs::remove_dir_all(import.scratch()).unwrap();
    import.stand(&import.marker);
    let before = snapshot(&import.base);
    let error = create_scratch(&import.data).unwrap_err().to_string();
    assert!(
        error.contains("a marker of an unfinished restore"),
        "{error}"
    );
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn a_declined_confirmation_changes_nothing() {
    let import = unconfirmed();
    // The record's parent is made only after consent.
    fs::remove_dir(import.data_home.join("projects")).unwrap();
    let before = snapshot(&import.base);
    let run = confirm_with(&import, &ids(&["tsk_a"]), || Err(refused("declined")));
    run.refused("declined");
    assert_eq!(run.shown, Some(ids(&["tsk_a"])));
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn an_absent_record_parent_is_made_private_after_consent_and_bound() {
    let import = unconfirmed();
    let projects = import.data_home.join("projects");
    fs::remove_dir(&projects).unwrap();
    let run = confirm_with(&import, &ids(&["tsk_a"]), || {
        assert!(!projects.exists());
        Ok(())
    });
    let record = run.result.unwrap();
    assert_eq!(fs::metadata(&projects).unwrap().mode() & 0o7777, 0o700);
    assert_eq!(record.projects, identity(&projects));
    assert_eq!(record.project_record, Expected::Absent);
    assert_eq!(written(&import), record);
}

#[test]
fn matching_discovery_entries_are_bound_by_identity() {
    let import = unconfirmed_with_data_name("data with space");
    import.publish();
    let record = confirm(&import).result.unwrap();
    assert_eq!(
        record.project_record,
        Expected::Present(identity(&import.record_entry()))
    );
    assert_eq!(
        record.pointer,
        Expected::Present(identity(&import.pointer_entry()))
    );
    import.stand(&import.marker);
    for command in [Command::Continue, Command::Abandon] {
        assert!(import.passes(command).drift.is_empty());
    }
}

#[test]
fn a_conflicting_or_unsafe_discovery_entry_is_refused_before_consent() {
    type Change = fn(&Path, &str);
    let changes: [Change; 4] = [
        |path, _| file(path, b"prj_other\n", 0o644),
        |path, _| symlink("missing", path).unwrap(),
        |path, _| directory(path),
        // The right bytes, under a second name.
        |path, mapping| {
            let linked = path.with_extension("linked");
            file(&linked, mapping.as_bytes(), 0o644);
            fs::hard_link(linked, path).unwrap();
        },
    ];
    for change in changes {
        for (name, of_record) in [("project record", true), ("project pointer", false)] {
            let import = unconfirmed();
            if of_record {
                let mapping = format!("{}\n", import.root().to_str().unwrap());
                change(&import.record_entry(), &mapping);
            } else {
                change(&import.pointer_entry(), &format!("{PROJECT}\n"));
            }
            let before = snapshot(&import.base);
            let run = confirm(&import);
            run.refused(&format!("the {name} holds something else"));
            assert_eq!(run.shown, None);
            assert_eq!(snapshot(&import.base), before);
        }
    }
}

#[test]
fn an_alias_of_a_task_id_is_refused_before_consent() {
    let import = unconfirmed();
    let run = confirm_with(&import, &ids(&["tsk_a", "TSK_A"]), || Ok(()));
    run.refused("two task ids differ only in ASCII case");
    assert_eq!(run.shown, None);
    let run = confirm_with(&import, &ids(&["Tsk_a"]), || Ok(()));
    run.refused("aliases a task id");
    assert_eq!(run.shown, None);
    assert!(!record_path(&import).exists());
}

#[test]
fn a_destination_that_changes_while_confirmed_is_not_recorded() {
    type Change = fn(&Import);
    let changes: [Change; 4] = [
        |import| directory(&import.workspaces().join("tsk_b")),
        |import| {
            let adopted = import.workspaces().join("tsk_a");
            fs::rename(&adopted, import.base.join("aside")).unwrap();
            directory(&adopted);
        },
        |import| import.publish(),
        |import| {
            let projects = import.data_home.join("projects");
            fs::rename(&projects, import.base.join("aside")).unwrap();
            directory(&projects);
        },
    ];
    for change in changes {
        let import = unconfirmed();
        let run = confirm_with(&import, &ids(&["tsk_a", "tsk_b"]), || {
            change(&import);
            Ok(())
        });
        run.refused("the destination changed while it was confirmed");
        assert!(!record_path(&import).exists());
    }
}

#[test]
fn a_home_replaced_during_consent_gets_no_projects_directory() {
    let import = unconfirmed();
    fs::remove_dir(import.data_home.join("projects")).unwrap();
    let original = import.base.join("original-home");
    let replacement = import.base.join("replacement-home");
    directory(&replacement);
    file(&replacement.join("kept"), b"kept", 0o600);
    let mut before = None;

    let run = confirm_with(&import, &ids(&["tsk_a"]), || {
        fs::rename(&import.data_home, &original).unwrap();
        fs::rename(&replacement, &import.data_home).unwrap();
        before = Some(snapshot(&import.data_home));
        Ok(())
    });

    run.refused("the destination changed while it was confirmed");
    assert_eq!(run.shown, Some(ids(&["tsk_a"])));
    assert_eq!(snapshot(&import.data_home), before.unwrap());
    assert!(!import.data_home.join("projects").exists());
    assert!(!original.join("projects").exists());
    assert!(!import.root().join(NAME).exists());
    assert_eq!(scratch_names(&import), ["input"]);
}

#[test]
fn a_replacement_for_the_created_projects_directory_is_not_bound() {
    let import = unconfirmed();
    let projects = import.data_home.join("projects");
    fs::remove_dir(&projects).unwrap();
    let original = import.base.join("original-projects");
    let archive = archive_digest();
    let task_ids = ids(&["tsk_a", "tsk_b"]);
    let result = confirm_at(
        &selection(&import),
        &Source {
            project_id: PROJECT,
            archive_sha256: &archive,
            task_ids: &task_ids,
        },
        || BootId::from_current(Ok(BOOT.to_owned())),
        |_| Ok(()),
        &mut |step| {
            if matches!(step, Step::PublishRecord) {
                fs::rename(&projects, &original).unwrap();
                directory(&projects);
            }
            Ok(())
        },
    );
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("the destination changed while it was confirmed"),
        "{error}"
    );
    assert_ne!(identity(&projects), identity(&original));
    assert!(!import.root().join(NAME).exists());
    unpublished_record(&import);
}

#[test]
fn r107_syntax_applies_to_prospective_and_existing_mappings() {
    for name in ["data\rname", "data\nname"] {
        for existing in [false, true] {
            let mut import = unconfirmed_with_data_name(name);
            if existing {
                import.publish();
                import.record.project_record = Expected::Present(identity(&import.record_entry()));
                import.record.pointer = Expected::Present(identity(&import.pointer_entry()));
            }
            let before = snapshot(&import.base);
            let run = confirm(&import);
            run.refused("project record must hold one absolute path and a newline");
            assert_eq!(run.shown, None);
            assert_eq!(snapshot(&import.base), before);

            import.save();
            import.stand(&import.marker);
            for command in [Command::Continue, Command::Abandon] {
                let error = import.run(command).unwrap_err();
                assert!(
                    error.contains("project record must hold one absolute path and a newline"),
                    "{error}"
                );
            }
        }
    }
}

#[test]
fn r107_mapping_counts_the_newline_in_its_byte_limit() {
    // Exercise the grammar independently of the filesystem's path limits.
    let path = format!("/{}", "a".repeat(4094));
    let mapping = super::binding::record_mapping(&path).unwrap();
    assert_eq!(mapping.len(), 4096);
    assert_eq!(mapping, format!("{path}\n"));
    for path in [format!("{path}a"), "relative".into(), "/nul\0byte".into()] {
        assert!(super::binding::record_mapping(&path).is_err());
    }
}

#[test]
fn an_exposed_destination_is_refused() {
    for (path, reason) in [
        ("home", "the data home is not private"),
        ("home/projects", "the record parent is not private"),
    ] {
        let import = unconfirmed();
        fs::set_permissions(import.base.join(path), fs::Permissions::from_mode(0o750)).unwrap();
        let before = snapshot(&import.base);
        confirm(&import).refused(reason);
        assert_eq!(snapshot(&import.base), before);
    }
}

#[test]
fn confirmation_needs_no_marker_no_record_and_a_private_scratch_with_its_input() {
    type Change = fn(&Import);
    let cases: [(Change, &str); 5] = [
        (
            |import| import.stand(&import.marker),
            "a marker of an unfinished restore stands",
        ),
        (|import| import.save(), "a recovery record stands already"),
        (
            |import| {
                fs::set_permissions(import.scratch(), fs::Permissions::from_mode(0o750)).unwrap();
            },
            "is not this user's private directory",
        ),
        (
            |import| fs::remove_dir_all(import.scratch().join("input")).unwrap(),
            "the retained input is missing",
        ),
        (
            |import| fs::remove_dir_all(import.scratch()).unwrap(),
            "the recovery scratch is missing",
        ),
    ];
    for (change, reason) in cases {
        let import = unconfirmed();
        change(&import);
        let before = snapshot(&import.base);
        let run = confirm(&import);
        run.refused(reason);
        assert_eq!(run.shown, None, "{reason}");
        assert_eq!(snapshot(&import.base), before);
    }
}

#[test]
fn the_path_must_still_name_the_locked_data_directory() {
    let import = unconfirmed();
    let locked = import.base.join("locked");
    fs::rename(import.root(), &locked).unwrap();
    // Another directory takes the path. The lock is on the one moved away.
    directory(&import.root());
    let before = snapshot(&import.base);
    let run = confirm(&import);
    run.refused("the data directory is not the locked one");
    assert_eq!(run.shown, None);
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn an_unreadable_or_malformed_boot_id_writes_nothing() {
    let sources: [fn() -> io::Result<String>; 2] = [
        || Ok("invalid".into()),
        || Err(io::Error::from(io::ErrorKind::PermissionDenied)),
    ];
    for source in sources {
        let import = unconfirmed();
        let before = snapshot(&import.base);
        let archive = archive_digest();
        let task_ids = ids(&["tsk_a"]);
        let result = confirm_at(
            &selection(&import),
            &Source {
                project_id: PROJECT,
                archive_sha256: &archive,
                task_ids: &task_ids,
            },
            || BootId::from_current(source()),
            |_| panic!("consent is not asked"),
            &mut |_| Ok(()),
        );
        assert!(result.unwrap_err().to_string().contains("current boot id"));
        assert_eq!(snapshot(&import.base), before);

        let import = Import::new();
        let before = snapshot(&import.base);
        let result = rebind_at(
            &selection(&import),
            &Staged::default(),
            || BootId::from_current(source()),
            &mut |_| Ok(()),
        );
        assert!(result.unwrap_err().to_string().contains("current boot id"));
        assert_eq!(snapshot(&import.base), before);
    }
}

#[test]
fn a_binding_outside_its_bounds_is_never_written() {
    let import = unconfirmed();
    let before = snapshot(&import.base);
    let good = archive_digest();
    let upper = good.to_ascii_uppercase();
    for (project_id, archive_sha256, reason) in [
        ("../prj", good.as_str(), "the project id is not valid"),
        (PROJECT, upper.as_str(), "the archive digest is not valid"),
        (PROJECT, "9a", "the archive digest is not valid"),
    ] {
        let result = confirm_at(
            &selection(&import),
            &Source {
                project_id,
                archive_sha256,
                task_ids: &[],
            },
            || BootId::from_current(Ok(BOOT.to_owned())),
            |_| panic!("consent is not asked"),
            &mut |_| Ok(()),
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains(reason), "{error}");
    }
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn a_record_of_the_bound_is_written_and_read_and_one_byte_more_is_not() {
    for over in [0, 1] {
        let import = unconfirmed();
        confirm_with(&import, &ids(&["p"]), || Ok(()))
            .result
            .unwrap();
        // This synthetic string pads the encoded object. It proves the file
        // size bound, without exercising caller task ID checks or measuring RSS.
        let short = fs::metadata(record_path(&import)).unwrap().len();
        fs::remove_file(record_path(&import)).unwrap();
        let length = record::MAX_BYTES - short + 1 + over;
        let id = "p".repeat(usize::try_from(length).unwrap());
        let run = confirm_with(&import, &[id], || Ok(()));
        if over == 0 {
            run.result.unwrap();
            assert_eq!(
                fs::metadata(record_path(&import)).unwrap().len(),
                record::MAX_BYTES
            );
            import.stand(&import.marker);
            assert_eq!(import.passes(Command::Continue).record.task_ids.len(), 1);
        } else {
            run.refused("the recovery record is larger than its bound");
            assert_eq!(scratch_names(&import), ["input"]);
        }
    }
}

/// Which object a sync was given, by the name it has below the data directory.
fn synced(root: &Path, fd: BorrowedFd<'_>) -> String {
    fn find(directory: &Path, root: &Path, wanted: (u64, u64)) -> Option<String> {
        let metadata = fs::symlink_metadata(directory).ok()?;
        if (metadata.dev(), metadata.ino()) == wanted {
            let name = directory.strip_prefix(root).ok()?.to_str()?;
            return Some(name.to_owned());
        }
        if !metadata.is_dir() {
            return None;
        }
        fs::read_dir(directory)
            .ok()?
            .find_map(|entry| find(&entry.ok()?.path(), root, wanted))
    }
    let stat = nix::sys::stat::fstat(fd).unwrap();
    let name = find(root, root, (stat.st_dev, stat.st_ino)).expect("a named object");
    // The temporary's random part differs between runs.
    match name.split_once(".tmp-") {
        Some((head, _)) => format!("{head}.tmp"),
        None if name.is_empty() => ".".into(),
        None => name,
    }
}

fn label(root: &Path, step: &Step<'_>) -> String {
    match step {
        Step::WriteRecord => "write".into(),
        Step::PublishRecord => "publish".into(),
        Step::Sync(fd) => format!("sync {}", synced(root, *fd)),
    }
}

/// Confirm, or rebind, and fail at the step numbered `fail`.
fn publication(
    import: &Import,
    first: bool,
    fail: Option<usize>,
) -> (Vec<String>, std::result::Result<Record, String>) {
    let root = import.root();
    let mut steps = Vec::new();
    let mut gate = |step: Step<'_>| {
        steps.push(label(&root, &step));
        if fail == Some(steps.len() - 1) {
            return Err(io::Error::other("injected"));
        }
        Ok(())
    };
    let boot = || BootId::from_current(Ok(BOOT.to_owned()));
    let result = if first {
        let archive = archive_digest();
        let task_ids = ids(&["tsk_a", "tsk_b"]);
        confirm_at(
            &selection(import),
            &Source {
                project_id: PROJECT,
                archive_sha256: &archive,
                task_ids: &task_ids,
            },
            boot,
            |_| Ok(()),
            &mut gate,
        )
    } else {
        rebind_at(&selection(import), &Staged::default(), boot, &mut gate)
    }
    .map_err(|error| error.to_string());
    (steps, result)
}

/// The steps of one publication of the record. `.` is the data directory.
const PUBLICATION: [&str; 6] = [
    "sync .",
    "write",
    "sync archive-recovery/record.json.tmp",
    "publish",
    "sync archive-recovery",
    "sync .",
];

#[test]
fn the_input_is_durable_before_the_record_and_the_record_before_its_directories() {
    let (steps, result) = publication(&unconfirmed(), true, None);
    result.unwrap();
    let mut expected = vec![
        "sync archive-recovery/input/blobs/sha256",
        "sync archive-recovery/input/blobs",
        "sync archive-recovery/input/manifest.json",
        "sync archive-recovery/input/orch.db",
        "sync archive-recovery/input/repos",
        "sync archive-recovery/input",
    ];
    expected.extend(PUBLICATION);
    assert_eq!(steps, expected);

    // A rewrite syncs what it read before it writes, and then the same.
    let (steps, result) = publication(&Import::new(), false, None);
    result.unwrap();
    assert_eq!(steps, PUBLICATION);
}

#[test]
fn a_failed_step_is_an_error_and_leaves_the_old_record_or_the_whole_new_one() {
    for first in [true, false] {
        let fixture = || {
            if first {
                unconfirmed()
            } else {
                let mut import = Import::new();
                import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
                import.save();
                import
            }
        };
        let (steps, result) = publication(&fixture(), first, None);
        result.unwrap();
        let publish = steps.iter().position(|step| step == "publish").unwrap();
        for at in 0..steps.len() {
            let import = fixture();
            let old = fs::read(record_path(&import)).ok();
            let marker = fs::read(import.root().join(NAME)).ok();
            let scratch = scratch_names(&import);
            let expected = Record {
                boot_id: BootId::try_from(BOOT.to_owned()).unwrap(),
                ..import.record.clone()
            };
            let (done, result) = publication(&import, first, Some(at));
            assert!(result.unwrap_err().contains("injected"), "{first} {at}");
            assert_eq!(done.len(), at + 1, "{first} {at}");
            assert_eq!(fs::read(import.root().join(NAME)).ok(), marker);
            if at <= publish {
                assert_eq!(fs::read(record_path(&import)).ok(), old, "{first} {at}");
                if at >= publish - 1 {
                    assert_eq!(unpublished_record(&import), expected);
                } else {
                    assert_eq!(scratch_names(&import), scratch);
                }
            } else {
                assert_eq!(written(&import), expected, "{first} {at}");
                assert_eq!(scratch_names(&import), ["input", "record.json"]);
            }
        }
    }
}

#[test]
fn a_rewrite_after_a_reboot_records_the_boot_and_the_identities_of_now() {
    let mut import = Import::new();
    import.publish();
    let now = import.record.clone();
    import.record.boot_id = BootId::try_from(PRIOR_BOOT.to_owned()).unwrap();
    import.record.task_ids = ids(&["tsk_b", "Tsk_Z", "tsk_a"]);
    import.record.data_dir.identity = renumbered(&import.root());
    import.record.project_dir.identity = renumbered(&import.project);
    import.record.data_home.identity = renumbered(&import.data_home);
    import.record.projects = renumbered(&import.data_home.join("projects"));
    import.record.project_record = Expected::Present(renumbered(&import.record_entry()));
    import.record.pointer = Expected::Present(renumbered(&import.pointer_entry()));
    import.record.adoptions.insert(
        "tsk_a".into(),
        renumbered(&import.workspaces().join("tsk_a")),
    );
    import.save();

    let record = rebind(&import, &Staged::default(), BOOT).unwrap();
    let expected = Record {
        task_ids: ids(&["tsk_b", "Tsk_Z", "tsk_a"]),
        project_record: Expected::Present(identity(&import.record_entry())),
        pointer: Expected::Present(identity(&import.pointer_entry())),
        ..now
    };
    assert_eq!(record, expected);
    assert_eq!(written(&import), expected);
    assert_eq!(scratch_names(&import), ["input", "record.json"]);
    assert!(import.passes(Command::Continue).drift.is_empty());
}

#[test]
fn staged_files_are_bound_under_the_discovery_marker_alone() {
    let import = Import::new();
    // This fixture proves identity binding only. The publisher owns staging
    // and its precondition checks before it can pass a descriptor.
    let staged_path = import.base.join("staged");
    file(&staged_path, b"synthetic", 0o600);
    let held = File::open(&staged_path).unwrap();
    let staged = Staged {
        project_record: Some(&held),
        pointer: None,
    };
    let before = snapshot(&import.base);
    let error = rebind(&import, &staged, BOOT).unwrap_err();
    assert!(error.contains("before the discovery transition"), "{error}");
    assert_eq!(snapshot(&import.base), before);

    import.stand(&import.marker.discovery().unwrap());
    let record = rebind(&import, &staged, BOOT).unwrap();
    assert_eq!(
        record.project_record,
        Expected::Staged(identity(&staged_path))
    );
    assert_eq!(record.pointer, Expected::Absent);
    assert_eq!(written(&import), record);

    // Not yet published: the binding stays in its boot and is dropped in another.
    let kept = rebind(&import, &Staged::default(), BOOT).unwrap();
    assert_eq!(kept.project_record, record.project_record);
    let dropped = rebind(&import, &Staged::default(), PRIOR_BOOT).unwrap();
    assert_eq!(dropped.project_record, Expected::Absent);
    assert_eq!(
        dropped.boot_id,
        BootId::try_from(PRIOR_BOOT.to_owned()).unwrap()
    );
}

#[test]
fn a_published_staged_file_stays_bound_and_takes_no_second_one() {
    let mut import = Import::new();
    import.publish();
    import.record.project_record = Expected::Staged(identity(&import.record_entry()));
    import.save();
    import.stand(&import.marker.discovery().unwrap());
    // The pointer was never preflighted, so its file is not this import's.
    let error = rebind(&import, &Staged::default(), BOOT).unwrap_err();
    assert!(error.contains("drifted: project pointer"), "{error}");

    fs::remove_file(import.pointer_entry()).unwrap();
    let record = rebind(&import, &Staged::default(), BOOT).unwrap();
    assert_eq!(
        record.project_record,
        Expected::Staged(identity(&import.record_entry()))
    );

    let held = File::open(import.record_entry()).unwrap();
    let staged = Staged {
        project_record: Some(&held),
        pointer: None,
    };
    let before = snapshot(&import.base);
    let error = rebind(&import, &staged, BOOT).unwrap_err();
    assert!(error.contains("a name that is taken"), "{error}");
    assert_eq!(snapshot(&import.base), before);
}

#[test]
fn a_rewrite_refuses_destination_drift_after_recovery_verification() {
    let changes: [fn(&Import); 3] = [
        |import| directory(&import.workspaces().join("tsk_b")),
        |import| {
            let record = import.record_entry();
            fs::rename(&record, import.base.join("original-record")).unwrap();
            import.publish();
        },
        |import| {
            let home = &import.data_home;
            fs::rename(home, import.base.join("original-home")).unwrap();
            directory(home);
            // The child directory and discovery inode are still the same.
            fs::rename(
                import.base.join("original-home/projects"),
                home.join("projects"),
            )
            .unwrap();
        },
    ];
    for change in changes {
        let mut import = Import::new();
        import.publish();
        import.record.project_record = Expected::Present(identity(&import.record_entry()));
        import.record.pointer = Expected::Present(identity(&import.pointer_entry()));
        import.save();
        let old_record = fs::read(record_path(&import)).unwrap();
        let old_marker = fs::read(import.root().join(NAME)).unwrap();

        let error = rebind_at(
            &selection(&import),
            &Staged::default(),
            || BootId::from_current(Ok(BOOT.to_owned())),
            &mut |step| {
                if matches!(step, Step::PublishRecord) {
                    change(&import);
                }
                Ok(())
            },
        )
        .unwrap_err()
        .to_string();

        assert!(
            error.contains("the destination changed under the lock"),
            "{error}"
        );
        assert_eq!(fs::read(record_path(&import)).unwrap(), old_record);
        assert_eq!(fs::read(import.root().join(NAME)).unwrap(), old_marker);
        assert_eq!(unpublished_record(&import), import.record);
    }
}

#[test]
fn a_rewrite_refuses_what_recovery_refuses_and_changes_nothing() {
    type Change = fn(&Import);
    let changes: [(Change, &str); 4] = [
        (
            |import| fs::remove_file(import.root().join(NAME)).unwrap(),
            "no import is unfinished",
        ),
        (
            |import| import.stand(&import.marker.back().unwrap()),
            "abandonment has begun",
        ),
        (
            |import| file(&import.pointer_entry(), b"prj_other\n", 0o644),
            "the discovery entries drifted",
        ),
        (
            |import| directory(&import.workspaces().join("tsk_b")),
            "the workspace adoptions are not the confirmed ones",
        ),
    ];
    for (change, reason) in changes {
        let import = Import::new();
        change(&import);
        let before = snapshot(&import.base);
        let error = rebind(&import, &Staged::default(), BOOT).unwrap_err();
        assert!(error.contains(reason), "{error}");
        assert_eq!(snapshot(&import.base), before);
    }
}
