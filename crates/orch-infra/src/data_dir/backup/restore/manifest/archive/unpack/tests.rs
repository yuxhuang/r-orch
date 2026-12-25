use super::{
    super::tests::{Item, NAME, backup_of, blob, header, manifest_of, pack, place, position},
    *,
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

const SCRATCH: &str = "scratch";
const CANARY: &str = "canary";

/// A file whose header names it a database at `schema`, which is all the full
/// backup reader takes from it.
fn database(schema: u32) -> Vec<u8> {
    let mut bytes = vec![0; 600];
    bytes[..16].copy_from_slice(b"SQLite format 3\0");
    bytes[60..64].copy_from_slice(&schema.to_be_bytes());
    bytes
}

/// The database and four blobs: one empty, one short, one over a block and one
/// over the copy buffer.
fn payloads() -> Vec<(String, Vec<u8>)> {
    vec![
        ("orch.db".to_owned(), database(11)),
        blob(b""),
        blob(b"abc"),
        blob(&[9; 1000]),
        blob(&vec![5; 200_000]),
    ]
}

fn backup() -> Vec<Item> {
    backup_of(payloads())
}

/// The parent of the scratch directory, holding one file that nothing may touch.
struct Parent {
    temp: tempfile::TempDir,
    dir: ConfinedDir,
}

impl Parent {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join(CANARY), b"keep").unwrap();
        let dir = ConfinedDir::open(temp.path()).unwrap();
        Self { temp, dir }
    }

    fn scratch(&self) -> std::path::PathBuf {
        self.temp.path().join(SCRATCH)
    }

    fn is_as_before(&self) {
        assert_eq!(self.dir.list().unwrap(), [OsStr::new(CANARY)]);
        assert_eq!(fs::read(self.temp.path().join(CANARY)).unwrap(), b"keep");
    }
}

/// Every entry below `root`: a directory's name ends in `/` and holds nothing.
fn tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![String::new()];
    while let Some(prefix) = pending.pop() {
        for entry in fs::read_dir(root.join(&prefix)).unwrap() {
            let entry = entry.unwrap();
            let name = format!("{prefix}{}", entry.file_name().into_string().unwrap());
            let metadata = entry.metadata().unwrap();
            let mode = metadata.permissions().mode() & 0o7777;
            if metadata.is_dir() {
                assert_eq!(mode, 0o700, "{name}");
                found.insert(format!("{name}/"), Vec::new());
                pending.push(format!("{name}/"));
            } else {
                assert!(metadata.is_file(), "{name}");
                assert_eq!(mode, 0o600, "{name}");
                found.insert(name, fs::read(entry.path()).unwrap());
            }
        }
    }
    found
}

/// The tree an archive of these members stands for.
fn stated(items: &[Item]) -> BTreeMap<String, Vec<u8>> {
    items
        .iter()
        .map(|Item(name, _, body)| (name.clone(), body.clone()))
        .collect()
}

fn run<'a>(bytes: &[u8], parent: &'a Parent) -> Result<Unpacked<'a>, String> {
    run_at(bytes, parent, |_, _| Ok(()))
}

/// [`run`], with `probe` called at each point of the attempt, given the folder
/// that holds the archive.
fn run_at<'a>(
    bytes: &[u8],
    parent: &'a Parent,
    mut probe: impl FnMut(Point, &Path) -> io::Result<()>,
) -> Result<Unpacked<'a>, String> {
    let (source, dir) = place(bytes);
    unpack_at(
        &dir,
        NAME.as_ref(),
        &parent.dir,
        SCRATCH,
        u64::MAX,
        0,
        &mut |point| probe(point, source.path()),
    )
    .map_err(|error| error.to_string())
}

/// A refusal that says why and leaves nothing of the attempt.
fn refusal(bytes: &[u8], reason: &str) {
    let parent = Parent::new();
    let error = run(bytes, &parent).expect_err(reason);
    assert!(error.contains(reason), "{reason}: {error}");
    parent.is_as_before();
}

#[test]
fn a_packed_backup_unpacks_into_exactly_the_layout_it_states() {
    let items = backup();
    let bytes = pack(&items);
    let parent = Parent::new();
    let (source, dir) = place(&bytes);
    let unpacked = unpack(&dir, NAME.as_ref(), &parent.dir, SCRATCH, u64::MAX, 0).unwrap();

    assert_eq!(tree(&parent.scratch()), stated(&items));
    let root = fs::metadata(parent.scratch()).unwrap();
    assert_eq!(root.permissions().mode() & 0o7777, 0o700);
    let names: Vec<_> = unpacked
        .manifest
        .files
        .iter()
        .map(|row| row.name.clone())
        .collect();
    let expected: Vec<_> = payloads().into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, expected);
    assert_eq!(unpacked.manifest.schema_version, 11);
    assert_eq!(unpacked.manifest_digest, BlobHash::of(&items[0].2));
    assert_eq!(unpacked.payload_bytes, 600 + 3 + 1000 + 200_000);
    assert_eq!(fs::read(source.path().join(NAME)).unwrap(), bytes);
    assert_eq!(dir.list().unwrap(), [OsStr::new(NAME)]);
    assert_eq!(
        parent.dir.list().unwrap(),
        [OsStr::new(CANARY), OsStr::new(SCRATCH)]
    );

    unpacked.scratch.discard().unwrap();
    parent.is_as_before();
}

#[test]
fn a_backup_without_blobs_keeps_its_empty_blob_and_repository_directories() {
    let items = backup_of(vec![("orch.db".to_owned(), database(11))]);
    let parent = Parent::new();
    let unpacked = run(&pack(&items), &parent).unwrap();

    let found = tree(&parent.scratch());
    assert_eq!(found, stated(&items));
    let directories: Vec<_> = found.keys().filter(|name| name.ends_with('/')).collect();
    assert_eq!(directories, ["blobs/", "blobs/sha256/", "repos/"]);
    unpacked.scratch.discard().unwrap();
    parent.is_as_before();
}

#[test]
fn members_may_come_before_their_directories() {
    let mut items = backup();
    items[1..].reverse();
    let parent = Parent::new();
    let unpacked = run(&pack(&items), &parent).unwrap();

    assert_eq!(tree(&parent.scratch()), stated(&items));
    unpacked.scratch.discard().unwrap();
    parent.is_as_before();
}

#[test]
fn nothing_is_made_before_the_manifest_is_admitted() {
    // Each stops at the first point of the attempt that could write.
    let never = |_: Point, _: &Path| -> io::Result<()> { panic!("the scratch was created") };

    let parent = Parent::new();
    let (_source, dir) = place(&pack(&backup()));
    let error = unpack(&dir, NAME.as_ref(), &parent.dir, SCRATCH, 0, 0)
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("insufficient free space"), "{error}");
    parent.is_as_before();

    let mut unparsed = backup();
    unparsed[0].2 = b"{}".to_vec();
    let mut misplaced = backup();
    misplaced.swap(0, 1);
    let mut files = payloads();
    files[2].1 = b"abd".to_vec();
    let mut renamed = backup();
    renamed[0].2 = manifest_of(&files);
    for (items, reason) in [
        (unparsed, "not a full backup's manifest"),
        (misplaced, "manifest.json is not the first member"),
        (renamed, "stated under another hash"),
    ] {
        let parent = Parent::new();
        let error = run_at(&pack(&items), &parent, never).expect_err(reason);
        assert!(error.contains(reason), "{reason}: {error}");
        parent.is_as_before();
    }
}

#[test]
fn a_refusal_after_writing_began_removes_the_scratch() {
    // The last member is the largest blob, so every other one was written.
    let items = backup();
    let last = items.len() - 1;

    let mut damaged = items.clone();
    *damaged[last].2.last_mut().unwrap() ^= 1;
    refusal(
        &pack(&damaged),
        "differs from the manifest in size or SHA-256",
    );

    let mut longer = items.clone();
    longer[last].2.push(5);
    refusal(
        &pack(&longer),
        "differs from the manifest in size or SHA-256",
    );

    // A short one, so the archive is still long enough to be admitted.
    let mut missing = items.clone();
    missing.remove(position(&items, &blob(b"abc").0));
    refusal(&pack(&missing), "lacks a member");

    let mut repeated = items.clone();
    repeated.push(items[last].clone());
    refusal(&pack(&repeated), "does not owe, or one twice");

    let mut outside = items.clone();
    outside.push(Item("../canary".into(), b'0', b"gone".to_vec()));
    refusal(&pack(&outside), "does not owe, or one twice");

    let mut link = items.clone();
    link.push(Item("repos/link".into(), b'2', Vec::new()));
    refusal(&pack(&link), "a link, a special file or an extension");

    let mut cut = pack(&items);
    cut.truncate(cut.len() - 1024 - 512);
    refusal(&cut, "packed archive is truncated");

    let mut trailing = pack(&items);
    trailing.extend_from_slice(&header("orch.db", b'0', 0));
    refusal(&trailing, "end of the packed archive");
}

#[test]
fn the_unpacked_tree_is_held_to_the_full_backup_reader() {
    // The archive itself is whole. Only the reader of the tree opens the
    // database's header.
    let mut files = payloads();
    files[0].1 = database(10);
    refusal(
        &pack(&backup_of(files)),
        "the database is at schema version 10",
    );

    let mut files = payloads();
    files[0].1 = vec![7; 600];
    refusal(
        &pack(&backup_of(files)),
        "the database is not at the manifest's schema",
    );
}

#[test]
fn a_failure_at_any_point_removes_the_scratch() {
    let items = backup();
    let parent = Parent::new();
    let mut points = Vec::new();
    let unpacked = run_at(&pack(&items), &parent, |point, _| {
        points.push(point);
        Ok(())
    })
    .unwrap();
    unpacked.scratch.discard().unwrap();
    let mut expected = vec![Point::Created];
    expected.extend([Point::Member; 5]);
    expected.extend([Point::Written, Point::Verified]);
    assert_eq!(points, expected);

    for fail_at in 0..points.len() {
        let parent = Parent::new();
        let mut reached = 0;
        let error = run_at(&pack(&items), &parent, |_, _| {
            reached += 1;
            if reached > fail_at {
                return Err(io::Error::other("injected failure"));
            }
            Ok(())
        })
        .err()
        .unwrap();
        assert!(error.contains("injected failure"), "{fail_at}: {error}");
        parent.is_as_before();
    }
}

#[test]
fn an_entry_under_the_scratch_name_is_refused_and_left_alone() {
    let parent = Parent::new();
    fs::create_dir(parent.scratch()).unwrap();
    fs::write(parent.scratch().join("orch.db"), b"another").unwrap();
    let error = run(&pack(&backup()), &parent).err().unwrap();
    assert!(error.contains("File exists"), "{error}");
    assert_eq!(
        fs::read(parent.scratch().join("orch.db")).unwrap(),
        b"another"
    );
}

#[test]
fn a_tree_that_changed_before_it_was_verified_is_refused() {
    type Change = fn(&Path);
    let changes: [(Change, &str); 2] = [
        (
            |scratch| {
                // Another manifest of the same length.
                let path = scratch.join("manifest.json");
                let text = fs::read_to_string(&path).unwrap();
                let other = text.replace("\"schema_version\":11", "\"schema_version\":10");
                assert_ne!(other, text);
                fs::write(path, other).unwrap();
            },
            "not the admitted one",
        ),
        (
            |scratch| fs::write(scratch.join("orch.db"), database(10)).unwrap(),
            "differs from the manifest in size or SHA-256",
        ),
    ];
    for (change, reason) in changes {
        let parent = Parent::new();
        let scratch = parent.scratch();
        let error = run_at(&pack(&backup()), &parent, |point, _| {
            if point == Point::Written {
                change(&scratch);
            }
            Ok(())
        })
        .expect_err(reason);
        assert!(error.contains(reason), "{reason}: {error}");
        parent.is_as_before();
    }
}

#[test]
fn an_archive_that_changed_or_was_replaced_is_refused() {
    let bytes = pack(&backup());
    type Change = fn(&Path);
    let changes: [(Change, &str); 2] = [
        (
            |source| {
                let file = fs::OpenOptions::new()
                    .write(true)
                    .open(source.join(NAME))
                    .unwrap();
                file.set_modified(std::time::SystemTime::UNIX_EPOCH)
                    .unwrap();
            },
            "changed while it was read",
        ),
        (
            |source| {
                // The held file is untouched apart from its name.
                fs::rename(source.join(NAME), source.join("moved")).unwrap();
                fs::write(source.join(NAME), b"another").unwrap();
            },
            "entry identity changed",
        ),
    ];
    for (change, reason) in changes {
        let parent = Parent::new();
        let error = run_at(&bytes, &parent, |point, source| {
            if point == Point::Verified {
                change(source);
            }
            Ok(())
        })
        .expect_err(reason);
        assert!(error.contains(reason), "{reason}: {error}");
        parent.is_as_before();
    }
}

#[test]
fn cleanup_removes_only_what_the_attempt_made_and_says_what_it_left() {
    let parent = Parent::new();
    let outside = parent.temp.path().join(CANARY);
    let scratch = parent.scratch();
    let (name, _) = blob(b"abc");
    let (replaced, _) = blob(&[9; 1000]);
    let substitute = parent.temp.path().join("substitute");
    let error = run_at(&pack(&backup()), &parent, |point, _| {
        if point == Point::Written {
            fs::remove_file(scratch.join(&name)).unwrap();
            symlink(&outside, scratch.join(&name)).unwrap();
            // Made while the file it replaces exists, so it is another inode.
            fs::write(&substitute, b"a substitute").unwrap();
            fs::rename(&substitute, scratch.join(&replaced)).unwrap();
            fs::write(scratch.join("repos/foreign"), b"not ours").unwrap();
        }
        Ok(())
    })
    .err()
    .unwrap();

    assert!(error.contains("cleanup of"), "{error}");
    assert_eq!(fs::read(&outside).unwrap(), b"keep");
    assert_eq!(fs::read_link(scratch.join(&name)).unwrap(), outside);
    assert_eq!(
        fs::read(scratch.join("repos/foreign")).unwrap(),
        b"not ours"
    );
    assert_eq!(fs::read(scratch.join(&replaced)).unwrap(), b"a substitute");
    // Everything the attempt still owned is gone.
    assert!(!scratch.join("orch.db").exists());
    assert!(!scratch.join("manifest.json").exists());
    assert!(!scratch.join(blob(b"").0).exists());
}

#[test]
fn a_name_that_appears_where_a_payload_goes_is_not_overwritten() {
    let parent = Parent::new();
    let scratch = parent.scratch();
    let error = run_at(&pack(&backup()), &parent, |point, _| {
        if point == Point::Member && !scratch.join("orch.db").exists() {
            fs::write(scratch.join("orch.db"), b"planted").unwrap();
        }
        Ok(())
    })
    .err()
    .unwrap();

    assert!(error.contains("File exists"), "{error}");
    assert!(error.contains("cleanup of"), "{error}");
    assert_eq!(fs::read(scratch.join("orch.db")).unwrap(), b"planted");
    assert!(!scratch.join("manifest.json").exists());
    assert!(!scratch.join("blobs").exists());
}

#[test]
fn discarding_a_scratch_that_was_moved_removes_nothing() {
    let parent = Parent::new();
    let unpacked = run(&pack(&backup()), &parent).unwrap();
    let moved = parent.temp.path().join("moved");
    fs::rename(parent.scratch(), &moved).unwrap();
    fs::create_dir(parent.scratch()).unwrap();
    let before = tree(&moved);

    assert!(unpacked.scratch.discard().is_err());
    assert_eq!(tree(&moved), before);
    assert!(parent.scratch().is_dir());
}
