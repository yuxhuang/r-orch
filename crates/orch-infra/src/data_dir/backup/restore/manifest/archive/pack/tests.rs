use super::super::tests::limits::{CEILING, measured};
use super::*;
use crate::data_dir::confined::{PUBLICATION_FAULT, PublicationPhase};
use std::{
    fs,
    os::unix::fs::{FileExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const NAME: &str = "export.tar";
const FREE: u64 = 1 << 40;

struct Fixture {
    root: tempfile::TempDir,
    backup: ConfinedDir,
    parent: ConfinedDir,
    files: usize,
}

impl Fixture {
    fn new(blobs: &[&[u8]]) -> Self {
        let root = tempfile::tempdir().expect("create archive fixture root");
        let backup = root.path().join("backup");
        let parent = root.path().join("destination");
        fs::create_dir_all(backup.join("blobs/sha256")).expect("create backup blob root");
        fs::create_dir(backup.join("repos")).expect("create empty repository root");
        fs::create_dir(&parent).expect("create archive destination");
        let mut files = vec![(DATABASE.to_owned(), vec![7; 4096])];
        files.extend(blobs.iter().map(|bytes| super::super::tests::blob(bytes)));
        for (name, data) in &files {
            let path = backup.join(name);
            fs::create_dir_all(path.parent().expect("fixture payload has a parent"))
                .expect("create fixture payload directory");
            fs::write(path, data).expect("write fixture payload");
        }
        let mut manifest = super::super::tests::manifest_of(&files);
        manifest.resize(manifest.len().max(1000), b' ');
        fs::write(backup.join(MANIFEST), manifest).expect("write fixture manifest");
        Self {
            root,
            backup: ConfinedDir::open(&backup).expect("open fixture backup"),
            parent: ConfinedDir::open(&parent).expect("open fixture destination"),
            files: files.len(),
        }
    }

    fn destination(&self) -> PathBuf {
        self.root.path().join("destination")
    }

    fn output(&self) -> PathBuf {
        self.destination().join(NAME)
    }

    fn pack(&self) -> Result<Packed, DataDirError> {
        pack(
            &self.backup,
            self.files,
            &self.parent,
            OsStr::new(NAME),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        )
    }

    fn probe(
        &self,
        probe: &mut dyn FnMut(Phase, &File) -> io::Result<()>,
    ) -> Result<Packed, DataDirError> {
        pack_inner(
            &self.backup,
            self.files,
            &self.parent,
            OsStr::new(NAME),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
            probe,
        )
    }

    fn read_name(&self) {
        let archive = super::super::read(&self.parent, OsStr::new(NAME), FREE, 0)
            .expect("read the published archive");
        let manifest = fs::read(self.root.path().join("backup/manifest.json"))
            .expect("read the source manifest");
        assert_eq!(archive.manifest.files.len(), self.files);
        assert_eq!(archive.manifest_digest, BlobHash::of(&manifest));
    }
}

#[test]
fn export_limits_are_inclusive_and_rows_win() {
    for files in [1_048_575, 1_048_576] {
        for bytes in [201_326_591, 201_326_592] {
            admission::check_export(files, bytes).unwrap();
        }
    }
    for (files, bytes, expected) in [
        (
            1_048_577,
            201_326_593,
            "the backup has 1048577 files and an export holds at most 1048576",
        ),
        (
            1_048_576,
            201_326_593,
            "the backup's manifest is 201326593 bytes and an export holds at most 201326592",
        ),
    ] {
        let error = admission::check_export(files, bytes).unwrap_err();
        assert_eq!(error.exit_code(), 1);
        assert_eq!(
            error.to_string(),
            format!("export refused: {expected}; use `orch db backup`")
        );
    }
}

#[test]
fn the_limits_win_before_create_with_a_live_fault_control() {
    let f = Fixture::new(&[]);
    let manifest = f.root.path().join("backup/manifest.json");
    for (files, oversize_manifest, expected) in [
        (f.files, false, "injected publication failure"),
        (1_048_577, false, "1048577 files"),
        (f.files, true, "201326593 bytes"),
        (1_048_577, true, "1048577 files"),
    ] {
        if oversize_manifest {
            fs::OpenOptions::new()
                .write(true)
                .open(&manifest)
                .unwrap()
                .set_len(201_326_593)
                .unwrap();
        }
        PUBLICATION_FAULT.set(Some((PublicationPhase::Write, false)));
        let error = pack(
            &f.backup,
            files,
            &f.parent,
            OsStr::new(NAME),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        )
        .unwrap_err();
        let armed = PUBLICATION_FAULT.replace(None).is_some();
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(armed, files != f.files || oversize_manifest);
        assert!(!f.output().exists());
    }
    fs::set_permissions(f.destination(), fs::Permissions::from_mode(0o500)).unwrap();
    let error = f.pack().unwrap_err();
    assert!(error.to_string().contains("201326593 bytes"), "{error}");
    fs::set_permissions(f.destination(), fs::Permissions::from_mode(0o700)).unwrap();

    if !nix::unistd::geteuid().is_root() {
        let f = Fixture::new(&[]);
        fs::set_permissions(f.destination(), fs::Permissions::from_mode(0o500)).unwrap();
        let result = f.pack();
        fs::set_permissions(f.destination(), fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            matches!(result, Err(DataDirError::Confined(ConfinedError::Io(error)))
            if error.kind() == io::ErrorKind::PermissionDenied)
        );
    }
}

#[test]
fn packed_headers_pin_offsets_modes_and_the_exact_trailer() {
    let f = Fixture::new(&[b"abc", b""]);
    let packed = f.pack().unwrap();
    assert_eq!(packed.bytes, 12_288);
    assert!(matches!(packed.publication, Publication::Durable));
    let bytes = fs::read(f.output()).unwrap();
    let metadata = fs::metadata(f.output()).unwrap();
    assert_eq!(metadata.mode() & 0o7777, 0o600);
    assert_eq!(metadata.nlink(), 1);

    let (abc, _) = super::super::tests::blob(b"abc");
    let (empty, _) = super::super::tests::blob(b"");
    for (at, name, size, is_dir) in [
        (0, MANIFEST, 1000, false),
        (1536, "blobs/", 0, true),
        (2048, "blobs/sha256/", 0, true),
        (2560, &abc[..16], 0, true),
        (3072, &abc[..19], 0, true),
        (3584, &abc, 3, false),
        (4608, &empty[..16], 0, true),
        (5120, &empty[..19], 0, true),
        (5632, &empty, 0, false),
        (6144, DATABASE, 4096, false),
        (10752, "repos/", 0, true),
    ] {
        let raw = &bytes[at..at + 512];
        assert_eq!(&raw[..name.len()], name.as_bytes());
        assert_eq!(raw[name.len()], 0);
        assert_eq!(&raw[124..136], format!("{size:011o}\0").as_bytes());
        let header = Header::from_byte_slice(raw);
        assert_eq!(header.mode().unwrap(), if is_dir { 0o700 } else { 0o600 });
        assert_eq!(
            (
                header.uid().unwrap(),
                header.gid().unwrap(),
                header.mtime().unwrap()
            ),
            (0, 0, 0)
        );
    }
    assert_eq!(&bytes[4096..4099], b"abc");
    assert_eq!(&bytes[11264..], &[0; 1024]);
    assert_eq!(packed.manifest_digest, BlobHash::of(&bytes[512..1512]));
    f.read_name();

    fs::rename(f.output(), f.destination().join("first.tar")).unwrap();
    assert!(matches!(
        f.pack().unwrap().publication,
        Publication::Durable
    ));
    assert_eq!(fs::read(f.output()).unwrap(), bytes);
}

#[test]
fn padding_around_blocks_and_copy_chunks_preserves_the_next_member() {
    for size in [511, 512, 513, 65_535, 65_536, 65_537] {
        let data = vec![3; size];
        let f = Fixture::new(&[&data]);
        assert!(matches!(
            f.pack().unwrap().publication,
            Publication::Durable
        ));
        let bytes = fs::read(f.output()).unwrap();
        assert_eq!(&bytes[4096..4096 + size], &data);
        let next = 4096 + size.next_multiple_of(512);
        assert!(bytes[4096 + size..next].iter().all(|byte| *byte == 0));
        assert_eq!(&bytes[next..next + DATABASE.len()], DATABASE.as_bytes());
        f.read_name();
    }
}

#[test]
fn large_size_record_and_length_use_the_octal_transition() {
    for (size, wanted, pax) in [
        (4096, 8704, false),
        (8_589_934_591, 8_589_939_200, false),
        (8_589_934_592, 8_589_940_224, true),
        (8_589_934_593, 8_589_940_736, true),
    ] {
        assert_eq!(archive_length([1000, 0, 0, size, 0]).unwrap(), wanted);
        let mut builder = Builder::new(Vec::new());
        append_member(&mut builder, DATABASE, false, size, |_| Ok(())).unwrap();
        let bytes = builder.into_inner().unwrap();
        let file = tempfile::tempfile().unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        let found = super::super::member(&file, 0, bytes.len() as u64)
            .unwrap()
            .unwrap();
        assert_eq!((found.name.as_str(), found.size), (DATABASE, size));
        assert_eq!(found.data, if pax { 1536 } else { 512 });
        if pax {
            assert_eq!(&bytes[512..531], format!("19 size={size}\n").as_bytes());
            assert_eq!(&bytes[1024 + 124..1024 + 136], b"00000000000\0");
        } else {
            assert_eq!(&bytes[124..136], format!("{size:011o}\0").as_bytes());
        }
    }
    assert!(archive_length([u64::MAX]).is_err());
    assert!(archive_length([u64::MAX - 511]).is_err());
}

#[test]
fn space_callbacks_see_exact_remaining_bytes_and_own_no_destination_name() {
    for fail in [Some(12_288), Some(0), None] {
        let f = Fixture::new(&[b"", b"abc"]);
        let mut calls = Vec::new();
        if fail == Some(12_288) {
            PUBLICATION_FAULT.set(Some((PublicationPhase::Write, false)));
        }
        let result = pack(
            &f.backup,
            f.files,
            &f.parent,
            OsStr::new(NAME),
            &mut |bytes| {
                calls.push(bytes);
                assert!(!f.output().exists());
                if fail == Some(bytes) {
                    return Err(io::Error::other("space refused").into());
                }
                Ok(())
            },
            &mut |_| Ok(()),
        );
        assert_eq!(
            PUBLICATION_FAULT.replace(None).is_some(),
            fail == Some(12_288)
        );
        assert_eq!(
            calls,
            if fail == Some(12_288) {
                vec![12_288]
            } else {
                vec![12_288, 0]
            }
        );
        assert_eq!(f.output().exists(), fail.is_none());
        if fail.is_some() {
            assert_eq!(result.unwrap_err().to_string(), "space refused");
        } else {
            assert!(matches!(result.unwrap().publication, Publication::Durable));
        }
    }
}

#[test]
fn every_step_before_the_link_can_end_the_attempt_and_none_after_it() {
    let steps = [
        Step::Stage,
        Step::Member,
        Step::Sync,
        Step::ReadBack,
        Step::Link,
        Step::Linked,
    ];
    for refused_at in steps {
        let f = Fixture::new(&[b"abc"]);
        let mut seen = Vec::new();
        let result = pack(
            &f.backup,
            f.files,
            &f.parent,
            OsStr::new(NAME),
            &mut |_| Ok(()),
            &mut |step| {
                // The name appears between the admission and the notification.
                assert_eq!(f.output().exists(), step == Step::Linked, "{step:?}");
                seen.push(step);
                if step == refused_at {
                    return Err(io::Error::other("synthetic stop").into());
                }
                Ok(())
            },
        );
        assert_eq!(seen.last(), Some(&refused_at));
        if refused_at == Step::Linked {
            assert!(matches!(result.unwrap().publication, Publication::Durable));
            assert!(f.output().exists());
        } else {
            assert_eq!(result.unwrap_err().to_string(), "synthetic stop");
            assert_eq!(fs::read_dir(f.destination()).unwrap().count(), 0);
        }
    }
}

#[test]
fn source_changes_and_invalid_names_leave_the_destination_empty() {
    for kind in ["changed", "short", "long", "missing", "symlink", "hardlink"] {
        let f = Fixture::new(&[]);
        let path = f.root.path().join("backup/orch.db");
        let peer = f.root.path().join("peer");
        match kind {
            "changed" => fs::write(path, vec![8; 4096]).unwrap(),
            "short" => fs::write(path, vec![7; 4095]).unwrap(),
            "long" => fs::write(path, vec![7; 4097]).unwrap(),
            "missing" => fs::remove_file(path).unwrap(),
            "symlink" => {
                fs::rename(&path, &peer).unwrap();
                symlink(peer, path).unwrap();
            }
            "hardlink" => fs::hard_link(path, peer).unwrap(),
            _ => unreachable!(),
        }
        let error = f.pack().unwrap_err();
        let expected = match kind {
            "symlink" => "symbolic link refused",
            "hardlink" => "multiple hard links refused",
            "missing" => "No such file",
            _ => "differs from the manifest",
        };
        assert!(error.to_string().contains(expected), "{kind}: {error}");
        assert!(!f.output().exists());
    }
    let f = Fixture::new(&[]);
    let error = pack(
        &f.backup,
        f.files + 1,
        &f.parent,
        OsStr::new(NAME),
        &mut |_| panic!("space checked before row count"),
        &mut |_| panic!("a step before row count"),
    )
    .unwrap_err();
    assert!(error.to_string().contains("different file count"));
    for name in ["", ".", "..", "a/b", "a\0b"] {
        let error = pack(
            &f.backup,
            f.files,
            &f.parent,
            OsStr::new(name),
            &mut |_| panic!("space checked for invalid name"),
            &mut |_| panic!("a step for invalid name"),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            DataDirError::Confined(ConfinedError::InvalidName(_))
        ));
    }
    assert_eq!(fs::read_dir(f.destination()).unwrap().count(), 0);
}

#[test]
fn destination_collisions_leave_the_original_inode_even_for_a_valid_archive() {
    for kind in ["file", "link", "directory", "fifo", "archive"] {
        for late in [false, true] {
            let f = Fixture::new(&[]);
            let path = f.output();
            let create = || match kind {
                "file" => fs::write(&path, b"original").unwrap(),
                "link" => symlink("missing", &path).unwrap(),
                "directory" => fs::create_dir(&path).unwrap(),
                "fifo" => nix::unistd::mkfifo(&path, Mode::S_IRUSR).unwrap(),
                "archive" => assert!(matches!(
                    f.pack().unwrap().publication,
                    Publication::Durable
                )),
                _ => unreachable!(),
            };
            let identity = || {
                let stat = fs::symlink_metadata(&path).unwrap();
                (stat.ino(), stat.mode(), stat.len())
            };
            let mut original = None;
            if !late {
                create();
                original = Some(identity());
            }
            let error = f
                .probe(&mut |phase, _| {
                    if late && phase == Phase::BeforeLink {
                        create();
                        original = Some(identity());
                    }
                    Ok(())
                })
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "export refused: the destination name exists; nothing was replaced"
            );
            assert_eq!(Some(identity()), original);
            match kind {
                "file" => assert_eq!(fs::read(path).unwrap(), b"original"),
                "link" => assert_eq!(fs::read_link(path).unwrap(), Path::new("missing")),
                "archive" => f.read_name(),
                _ => {}
            }
        }
    }
}

#[test]
fn publication_uncertainty_keeps_the_complete_readable_archive() {
    let f = Fixture::new(&[]);
    PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
    let result = f.pack().unwrap();
    let Publication::Unconfirmed(error) = result.publication else {
        panic!("lost sync failure")
    };
    assert_eq!(error.to_string(), "injected publication failure");
    assert!(PUBLICATION_FAULT.replace(None).is_none());
    f.read_name();

    let f = Fixture::new(&[]);
    let result = f
        .probe(&mut |phase, _| {
            if phase == Phase::AfterLink {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            Ok(())
        })
        .unwrap();
    let Publication::Unconfirmed(ConfinedError::Io(error)) = result.publication else {
        panic!("lost link uncertainty")
    };
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    f.read_name();
}

#[test]
fn a_failed_sync_of_the_linked_file_is_unconfirmed_and_stops_before_the_directory_sync() {
    // With the name gone again, the staged inode has zero links: the failure
    // still follows a successful link and must not turn into a refusal.
    for gone in [false, true] {
        let f = Fixture::new(&[]);
        LINKED_SYNC_FAULT.set(Some(nix::libc::EIO));
        PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
        let mut seen = Vec::new();
        let result = f
            .probe(&mut |phase, _| {
                if matches!(phase, Phase::BeforeLink | Phase::AfterLink) {
                    let armed = LINKED_SYNC_FAULT.get().is_some();
                    seen.push((phase, f.output().exists(), armed));
                }
                if gone && phase == Phase::AfterLink {
                    fs::remove_file(f.output())?;
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            seen,
            [
                (Phase::BeforeLink, false, true),
                (Phase::AfterLink, true, true)
            ]
        );
        let Publication::Unconfirmed(ConfinedError::Io(error)) = result.publication else {
            panic!("lost the file sync failure: {:?}", result.publication)
        };
        assert_eq!(error.raw_os_error(), Some(nix::libc::EIO));
        assert!(LINKED_SYNC_FAULT.take().is_none());
        // Still armed: the directory sync was never attempted.
        assert!(PUBLICATION_FAULT.replace(None).is_some());
        assert_eq!(f.output().exists(), !gone);
        if !gone {
            f.read_name();
        }
    }
}

#[test]
fn failures_before_link_publish_nothing_and_readback_detects_changed_bytes() {
    for (phase, raw_error) in [
        (Phase::WritePayloads, nix::libc::EIO),
        (Phase::WritePayloads, nix::libc::ENOSPC),
        (Phase::FileSync, nix::libc::EIO),
        (Phase::BeforeLink, nix::libc::EIO),
    ] {
        let f = Fixture::new(&[&[3; 2 * COPY + 1]]);
        let error = f
            .probe(&mut |at, staged| {
                if at == phase
                    && (phase != Phase::WritePayloads || staged.metadata()?.len() >= COPY as u64)
                {
                    return Err(io::Error::from_raw_os_error(raw_error));
                }
                Ok(())
            })
            .unwrap_err();
        assert!(
            matches!(error, DataDirError::Io(error) if error.raw_os_error() == Some(raw_error))
        );
        assert!(!f.output().exists());
    }
    for (offset, byte, message) in [
        (512 + 999, b'\n', "manifest differs"),
        (4096, 9, "differs from the manifest in size or SHA-256"),
    ] {
        let f = Fixture::new(&[b"abc", b""]);
        let error = f
            .probe(&mut |phase, staged| {
                if phase == Phase::Readback {
                    staged.write_all_at(&[byte], offset)?;
                }
                Ok(())
            })
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        assert!(!f.output().exists());
    }
}

#[test]
fn publication_uses_the_opened_parent_after_rename_or_retarget() {
    for rename in [true, false] {
        let f = Fixture::new(&[]);
        let moved = f.root.path().join("moved");
        let alias = f.root.path().join("alias");
        symlink(f.destination(), &alias).unwrap();
        let held = if rename {
            ConfinedDir::open(&f.destination()).unwrap()
        } else {
            ConfinedDir::open(&fs::canonicalize(&alias).unwrap()).unwrap()
        };
        let result = pack_inner(
            &f.backup,
            f.files,
            &held,
            OsStr::new(NAME),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
            &mut |phase, _| {
                if phase == Phase::BeforeLink {
                    if rename {
                        fs::rename(f.destination(), &moved)?;
                        fs::create_dir(f.destination())?;
                    } else {
                        fs::create_dir(&moved)?;
                        fs::remove_file(&alias)?;
                        symlink(&moved, &alias)?;
                    }
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(matches!(result.publication, Publication::Durable));
        assert_eq!(moved.join(NAME).exists(), rename);
        assert_eq!(f.output().exists(), !rename);
        assert!(!alias.join(NAME).exists());
        super::super::read(&held, OsStr::new(NAME), FREE, 0).unwrap();
    }
}

#[test]
fn named_and_staged_files_require_different_link_counts_and_import_still_checks_space() {
    let f = Fixture::new(&[]);
    let packed = f.pack().unwrap();
    let file = File::open(f.output()).unwrap();
    assert!(read_staged(&file, packed.manifest_digest).is_err());
    let bytes = fs::read(f.output()).unwrap();
    let wrong_mode = f
        .parent
        .stage_publication(&bytes, Mode::from_bits_truncate(0o644))
        .unwrap();
    assert!(read_staged(&wrong_mode, packed.manifest_digest).is_err());
    let staged = f
        .parent
        .stage_publication(&bytes, Mode::from_bits_truncate(0o600))
        .unwrap();
    read_staged(&staged, packed.manifest_digest).unwrap();

    let one_byte_short = (5 << 30) + 1000 + 2 * 4096 + 8192 - 1;
    let error = super::super::unpack::unpack(
        &f.parent,
        OsStr::new(NAME),
        &f.parent,
        "scratch",
        one_byte_short,
        0,
    )
    .unwrap_err();
    assert!(error.to_string().contains("insufficient free space"));
    assert!(!f.destination().join("scratch").exists());

    fs::hard_link(f.output(), f.destination().join("other")).unwrap();
    let error = super::super::read(&f.parent, OsStr::new(NAME), FREE, 0).unwrap_err();
    assert!(matches!(
        error,
        DataDirError::Confined(ConfinedError::HardLink(_))
    ));
    let error =
        super::super::unpack::unpack(&f.parent, OsStr::new(NAME), &f.parent, "scratch", FREE, 0)
            .unwrap_err();
    assert!(matches!(
        error,
        DataDirError::Confined(ConfinedError::HardLink(_))
    ));
    assert!(!f.destination().join("scratch").exists());

    let layout = br#"{"kind":"full","schema_version":11,"files":[{"name":"orch.db","size":9223372036854775808,"sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}]}"#;
    assert_eq!(
        admission::check_layout(layout, u64::MAX).unwrap().1,
        1 << 63
    );
    assert!(
        admission::admit(layout, u64::MAX, u64::MAX, 0)
            .unwrap_err()
            .to_string()
            .contains("space requirement overflow")
    );
}

// Invoked explicitly for the E539 measurement. The fixture writes the manifest
// incrementally and uses distinct payloads so every row can pass full readback.
#[test]
#[ignore = "E539 resource proof: needs space and inodes for a million files and their archive"]
fn pack_at_both_real_e539_limits() {
    let f = Fixture::new(&[]);
    let backup = f.root.path().join("backup");
    let db = fs::read(backup.join(DATABASE)).unwrap();
    let mut manifest = BufWriter::new(File::create(backup.join(MANIFEST)).unwrap());
    write!(manifest,
        r#"{{"kind":"full","schema_version":11,"files":[{{"name":"orch.db","size":4096,"sha256":"{}"}}"#,
        BlobHash::of(&db)
    ).unwrap();
    for row in 1..admission::MAX_ARCHIVE_FILES {
        let payload = (row as u32).to_le_bytes();
        let hash = BlobHash::of(&payload).to_string();
        let name = format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4]);
        let path = backup.join(&name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, payload).unwrap();
        write!(
            manifest,
            r#",{{"name":"{name}","size":4,"sha256":"{hash}"}}"#
        )
        .unwrap();
    }
    manifest.write_all(b"]}").unwrap();
    manifest.flush().unwrap();
    let length = manifest.get_ref().metadata().unwrap().len() as usize;
    let mut remaining = admission::MAX_ARCHIVE_MANIFEST_BYTES
        .checked_sub(length)
        .unwrap();
    let padding = [b' '; COPY];
    while remaining != 0 {
        let chunk = remaining.min(padding.len());
        manifest.write_all(&padding[..chunk]).unwrap();
        remaining -= chunk;
    }
    manifest.flush().unwrap();
    drop(manifest);
    assert_eq!(
        fs::metadata(backup.join(MANIFEST)).unwrap().len(),
        201_326_592
    );
    let (result, peak) = measured("write", || {
        pack(
            &f.backup,
            1_048_576,
            &f.parent,
            OsStr::new(NAME),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        )
        .unwrap()
    });
    assert!(matches!(result.publication, Publication::Durable));
    assert_eq!(fs::metadata(f.output()).unwrap().len(), result.bytes);
    assert!(peak <= CEILING, "{peak}");
}

fn fixture_command(mut command: Command, f: &Fixture) -> Command {
    command
        .env_clear()
        .env("HOME", f.root.path())
        .env("TMPDIR", f.root.path())
        .current_dir(f.root.path())
        .stdin(Stdio::null());
    command
}

fn wait(mut child: std::process::Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().expect("poll the archive fixture child") {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait().expect("reap the archive fixture child");
            panic!("archive fixture child timed out");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn system_tar_lists_the_emitted_members_in_order() {
    let f = Fixture::new(&[b"abc", b""]);
    assert!(matches!(
        f.pack().unwrap().publication,
        Publication::Durable
    ));
    let listing = f.root.path().join("listing");
    let extracted = f.root.path().join("extracted");
    fs::create_dir(&extracted).expect("create the extraction folder");
    // Extracting verbosely lists each name as it is read, in archive order.
    let child = fixture_command(Command::new("/usr/bin/tar"), &f)
        .arg("-xvf")
        .arg(f.output())
        .arg("-C")
        .arg(&extracted)
        .stdout(File::create(&listing).unwrap())
        .spawn()
        .unwrap();
    assert!(wait(child).success());
    let (abc, _) = super::super::tests::blob(b"abc");
    let (empty, _) = super::super::tests::blob(b"");
    assert_eq!(
        fs::read_to_string(listing)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        [
            MANIFEST,
            "blobs/",
            "blobs/sha256/",
            &abc[..16],
            &abc[..19],
            &abc,
            &empty[..16],
            &empty[..19],
            &empty,
            DATABASE,
            "repos/"
        ],
    );
    // And each file holds the bytes of the backup that was packed.
    for name in [MANIFEST, &abc, &empty, DATABASE] {
        assert_eq!(
            fs::read(extracted.join(name)).expect(name),
            fs::read(f.root.path().join("backup").join(name)).expect(name),
            "{name}"
        );
    }
}

#[test]
fn publication_survives_the_after_link_cut_and_preserves_mode_in_each_umask() {
    use std::os::unix::process::ExitStatusExt;

    for (action, mask) in [
        ("before", "022"),
        ("after", "022"),
        ("complete", "000"),
        ("complete", "022"),
        ("complete", "077"),
        ("complete", "777"),
    ] {
        let f = Fixture::new(&[]);
        let child = fixture_command(Command::new(std::env::current_exe().unwrap()), &f)
            .env("PACK_TEST_FIXTURE", f.root.path())
            .env("PACK_TEST_ACTION", action)
            .env("PACK_TEST_MASK", mask)
            .args([
                "--exact",
                concat!(module_path!(), "::publication_child")
                    .split_once("::")
                    .unwrap()
                    .1,
            ])
            .spawn()
            .unwrap();
        let status = wait(child);
        match action {
            "complete" => assert!(status.success()),
            "after" => assert_eq!(status.code(), Some(73)),
            _ => assert_eq!(status.signal(), Some(nix::libc::SIGKILL)),
        }
        assert_eq!(f.output().exists(), action != "before");
        if action != "before" {
            f.read_name();
            let metadata = fs::metadata(f.output()).unwrap();
            assert_eq!(metadata.mode() & 0o7777, 0o600);
            assert_eq!(metadata.nlink(), 1);
        }
    }
}

#[test]
fn publication_child() {
    let Some(root) = std::env::var_os("PACK_TEST_FIXTURE") else {
        return;
    };
    let root = PathBuf::from(root);
    let backup = ConfinedDir::open(&root.join("backup")).unwrap();
    let parent = ConfinedDir::open(&root.join("destination")).unwrap();
    let mask = u32::from_str_radix(&std::env::var("PACK_TEST_MASK").unwrap(), 8).unwrap();
    // The harness executes this test alone in a fresh process.
    nix::sys::stat::umask(Mode::from_bits_truncate(mask));
    let action = std::env::var("PACK_TEST_ACTION").unwrap();
    if action == "after" {
        // The existing hook exits after the link and the linked file's sync,
        // before the directory sync.
        PUBLICATION_FAULT.set(Some((PublicationPhase::AfterLink, true)));
    }
    let result = pack_inner(
        &backup,
        1,
        &parent,
        OsStr::new(NAME),
        &mut |_| Ok(()),
        &mut |_| Ok(()),
        &mut |phase, _| {
            if action == "before" && phase == Phase::BeforeLink {
                nix::sys::signal::raise(nix::sys::signal::Signal::SIGKILL).unwrap();
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(action, "complete", "missed the publication cut");
    assert!(matches!(result.publication, Publication::Durable));
}
