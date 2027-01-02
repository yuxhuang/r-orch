//! Resource proofs of the packed path: peak memory at both real E539 limits, and
//! a database past the 8 GiB of the octal size field.
//!
//! The ignored tests write gigabytes. Run one at a time by its exact name with
//! nextest, which gives it a process of its own, so that the peak it reads is
//! its own:
//!
//! ```text
//! cargo nextest run -p orch-infra --lib --run-ignored only --no-capture \
//!     -E 'test(=<full name>)'
//! ```
//!
//! The extraction syncs every file it writes. `ARCHIVE_SCRATCH_DIR` may name
//! where it writes them; the memory it holds does not depend on that folder.
//!
//! The two halves of the 8 GiB check share `ARCHIVE_INTEROP_DIR`, an empty
//! folder with 40 GiB free. The first leaves `backup/` and `written/export.tar`
//! there, for independent tools to extract. The second takes every archive
//! that those tools then wrote into `others/` from `backup/`.
use super::super::{pack::Publication, unpack::unpack};
use super::*;
use nix::sys::resource::{UsageWho, getrusage};
use std::{
    env,
    fs::File,
    io::{BufWriter, Read},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    time::Instant,
};

/// The ceiling of the packed container proof plan, at either limit.
pub(in super::super) const CEILING: u64 = 1 << 30;
const PAST_EIGHT_GIB: u64 = (1 << 33) + 4096;
const END_MARK: &[u8] = b"past eight GiB";

/// The peak resident memory of this process so far, in bytes. Linux gives it in
/// KiB. It counts everything the process held before the work that is measured,
/// the making of the fixture too, and the peak of the runner that started the
/// process. So it can overstate that work and not understate it.
pub(in super::super) fn peak_memory() -> u64 {
    let usage = getrusage(UsageWho::RUSAGE_SELF).expect("read this process's resource use");
    u64::try_from(usage.max_rss()).expect("a size is not negative") * 1024
}

/// Run `work`, and give what it made with the peak that the process has reached
/// when it ends. The figures are printed for the record.
pub(in super::super) fn measured<T>(label: &str, work: impl FnOnce() -> T) -> (T, u64) {
    let before = peak_memory();
    let started = Instant::now();
    let made = work();
    let peak = peak_memory();
    eprintln!(
        "{label}: peak {peak} bytes, {before} before the work, ceiling {CEILING}, took {:?}",
        started.elapsed()
    );
    (made, peak)
}

fn database_header() -> Vec<u8> {
    let mut bytes = vec![0; 4096];
    bytes[..16].copy_from_slice(b"SQLite format 3\0");
    bytes[60..64].copy_from_slice(&11u32.to_be_bytes());
    bytes
}

/// Write a packed backup of `rows` file rows to `path`, the manifest padded with
/// spaces to `manifest_bytes`. Each blob holds its row number in four bytes, so
/// no two are alike. The headers are the test's own and not the writer's.
fn write_archive(path: &Path, rows: usize, manifest_bytes: usize) {
    let database = database_header();
    let payload = |row: usize| u32::try_from(row).expect("a row number").to_le_bytes();
    let mut directories = BTreeSet::from(["blobs/", "blobs/sha256/", "repos/"].map(str::to_owned));
    let mut manifest = Vec::with_capacity(manifest_bytes);
    write!(
        manifest,
        r#"{{"kind":"full","schema_version":11,"files":[{{"name":"orch.db","size":{},"sha256":"{}"}}"#,
        database.len(),
        BlobHash::of(&database)
    )
    .expect("write the first row");
    for row in 1..rows {
        let (name, body) = blob(&payload(row));
        write!(
            manifest,
            r#",{{"name":"{name}","size":{},"sha256":"{}"}}"#,
            body.len(),
            &name[19..]
        )
        .expect("write a row");
        directories.insert(name[..16].to_owned());
        directories.insert(name[..19].to_owned());
    }
    manifest.extend_from_slice(b"]}");
    assert!(manifest.len() <= manifest_bytes, "{}", manifest.len());
    manifest.resize(manifest_bytes, b' ');

    let mut out = BufWriter::new(File::create(path).expect("create the archive"));
    let mut member = |name: &str, kind: u8, body: &[u8]| {
        out.write_all(&header(name, kind, body.len() as u64))
            .expect("write a header");
        out.write_all(body).expect("write a member");
        let padding = body.len().next_multiple_of(512) - body.len();
        out.write_all(&[0; 512][..padding]).expect("pad a member");
    };
    member("manifest.json", b'0', &manifest);
    for name in &directories {
        member(name, b'5', &[]);
    }
    member("orch.db", b'0', &database);
    for row in 1..rows {
        let (name, body) = blob(&payload(row));
        member(&name, b'0', &body);
    }
    out.write_all(&[0; 1024]).expect("end the archive");
    out.flush().expect("flush the archive");
}

fn archive_of(rows: usize, manifest_bytes: usize) -> (tempfile::TempDir, ConfinedDir) {
    let temp = tempfile::tempdir().expect("create the archive folder");
    write_archive(&temp.path().join(NAME), rows, manifest_bytes);
    let dir = ConfinedDir::open(temp.path()).expect("open the archive folder");
    (temp, dir)
}

fn archive_at_both_limits() -> (tempfile::TempDir, ConfinedDir) {
    archive_of(
        admission::MAX_ARCHIVE_FILES,
        admission::MAX_ARCHIVE_MANIFEST_BYTES,
    )
}

#[test]
fn the_memory_meter_sees_memory_touched_and_freed() {
    const TOUCHED: usize = 256 << 20;
    drop(std::hint::black_box(vec![1u8; TOUCHED]));
    let peak = peak_memory();
    assert!(peak >= TOUCHED as u64, "{peak}");
}

/// A scaled check of the limit harness, not a measurement.
#[test]
fn the_archive_of_the_limit_proofs_is_unpacked_row_for_row_at_a_small_scale() {
    const ROWS: usize = 600;
    let (_source, dir) = archive_of(ROWS, 1 << 20);
    let parent = tempfile::tempdir().expect("create the scratch parent");
    let held = ConfinedDir::open(parent.path()).expect("open the scratch parent");
    let unpacked =
        unpack(&dir, NAME.as_ref(), &held, "scratch", u64::MAX, 0).expect("unpack the archive");
    assert_eq!(unpacked.manifest.files.len(), ROWS);
    unpacked.scratch.discard().expect("discard the scratch");
}

#[test]
#[ignore = "E539 resource proof: writes a 1.3 GiB archive"]
fn reading_at_both_real_e539_limits_stays_within_one_gib() {
    let (_source, dir) = archive_at_both_limits();
    let (packed, peak) = measured("read", || {
        read(&dir, NAME.as_ref(), u64::MAX, 0).expect("read the archive at both limits")
    });
    assert_eq!(packed.manifest.files.len(), admission::MAX_ARCHIVE_FILES);
    assert!(peak <= CEILING, "{peak}");
}

#[test]
#[ignore = "E539 resource proof: writes a 1.3 GiB archive and a million synced files"]
fn unpacking_at_both_real_e539_limits_stays_within_one_gib() {
    let (_source, dir) = archive_at_both_limits();
    let parent = match env::var_os("ARCHIVE_SCRATCH_DIR") {
        Some(folder) => tempfile::tempdir_in(folder),
        None => tempfile::tempdir(),
    }
    .expect("create the scratch parent");
    let held = ConfinedDir::open(parent.path()).expect("open the scratch parent");
    let (unpacked, peak) = measured("unpack", || {
        unpack(&dir, NAME.as_ref(), &held, "scratch", u64::MAX, 0)
            .expect("unpack the archive at both limits")
    });
    assert_eq!(unpacked.manifest.files.len(), admission::MAX_ARCHIVE_FILES);
    assert!(peak <= CEILING, "{peak}");
}

fn interop_dir() -> PathBuf {
    env::var_os("ARCHIVE_INTEROP_DIR")
        .expect("set ARCHIVE_INTEROP_DIR to an empty folder with 40 GiB free")
        .into()
}

/// The digest of a file too long to hold.
fn digest_of(path: &Path) -> String {
    let mut file = File::open(path).expect("open the file to digest");
    let mut digest = <sha2::Sha256 as sha2::Digest>::new();
    let mut buffer = vec![0; 1 << 20];
    loop {
        let read = file.read(&mut buffer).expect("read the file to digest");
        if read == 0 {
            break;
        }
        sha2::Digest::update(&mut digest, &buffer[..read]);
    }
    BlobHash::from_digest(sha2::Digest::finalize(digest).into()).to_string()
}

#[test]
#[ignore = "8 GiB interoperability, first half: writes into ARCHIVE_INTEROP_DIR"]
fn the_writer_publishes_a_database_past_eight_gib_within_one_gib() {
    let root = interop_dir();
    let backup = root.join("backup");
    let (blob_name, blob_bytes) = blob(b"abc");
    for directory in ["blobs/sha256", "repos"] {
        fs::create_dir_all(backup.join(directory)).expect("create the backup layout");
    }
    let blob_path = backup.join(&blob_name);
    fs::create_dir_all(blob_path.parent().expect("a blob has a shard")).expect("create the shard");
    fs::write(blob_path, &blob_bytes).expect("write the blob");
    // Sparse: only the header and the mark past 8 GiB are stored.
    let database = File::create_new(backup.join("orch.db")).expect("create the database");
    database.set_len(PAST_EIGHT_GIB).expect("size the database");
    database
        .write_all_at(&database_header(), 0)
        .expect("write the database header");
    database
        .write_all_at(END_MARK, PAST_EIGHT_GIB - END_MARK.len() as u64)
        .expect("write the mark at the end");
    let manifest = serde_json::to_vec(&json!({"kind": "full", "schema_version": 11, "files": [
        {"name": "orch.db", "size": PAST_EIGHT_GIB, "sha256": digest_of(&backup.join("orch.db"))},
        {"name": blob_name, "size": blob_bytes.len(), "sha256": &blob_name[19..]},
    ]}))
    .expect("encode the manifest");
    fs::write(backup.join("manifest.json"), &manifest).expect("write the manifest");

    let written = root.join("written");
    fs::create_dir(&written).expect("create the destination");
    let held = ConfinedDir::open(&backup).expect("open the backup");
    let destination = ConfinedDir::open(&written).expect("open the destination");
    let (packed, peak) = measured("write past 8 GiB", || {
        super::super::pack::pack(
            &held,
            2,
            &destination,
            NAME.as_ref(),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        )
        .expect("pack the database past 8 GiB")
    });
    assert!(matches!(packed.publication, Publication::Durable));
    assert!(peak <= CEILING, "{peak}");
}

#[test]
#[ignore = "8 GiB interoperability, second half: reads others/ in ARCHIVE_INTEROP_DIR"]
fn other_tools_archives_past_eight_gib_are_unpacked_within_one_gib() {
    let root = interop_dir();
    let manifest = fs::read(root.join("backup/manifest.json")).expect("read the source manifest");
    let others = ConfinedDir::open(&root.join("others")).expect("open the other tools' archives");
    let scratch = tempfile::tempdir_in(&root).expect("create the scratch parent");
    let held = ConfinedDir::open(scratch.path()).expect("open the scratch parent");
    let names = others.list().expect("list the other tools' archives");
    assert!(!names.is_empty(), "no archive to read");
    for name in names {
        let label = format!("unpack {}", name.to_string_lossy());
        let (unpacked, peak) = measured(&label, || {
            unpack(&others, &name, &held, "scratch", u64::MAX, 0).expect(&label)
        });
        // The extraction held every payload to the manifest of these bytes.
        assert_eq!(unpacked.manifest_digest, BlobHash::of(&manifest), "{label}");
        assert!(peak <= CEILING, "{label}: {peak}");
        unpacked.scratch.discard().expect("discard the scratch");
    }
}
