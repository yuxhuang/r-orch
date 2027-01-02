use super::*;
use serde_json::json;
use std::{collections::BTreeSet, fs};

#[cfg(target_os = "linux")]
pub(super) mod limits;

pub(super) const NAME: &str = "export.tar";

/// One member as a test states it: name, type flag and bytes.
#[derive(Clone)]
pub(super) struct Item(pub(super) String, pub(super) u8, pub(super) Vec<u8>);

impl From<(String, Vec<u8>)> for Item {
    fn from((name, body): (String, Vec<u8>)) -> Self {
        Self(name, b'0', body)
    }
}

/// A `ustar` header, written here so that the reader is held to the format and
/// not to an encoder of its own.
pub(super) fn header(name: &str, kind: u8, size: u64) -> [u8; 512] {
    let mut block = [0u8; 512];
    block[..name.len()].copy_from_slice(name.as_bytes());
    block[100..108].copy_from_slice(b"0000600\0");
    block[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
    block[156] = kind;
    block[257..265].copy_from_slice(b"ustar\x0000");
    seal(&mut block);
    block
}

/// Write the checksum of the header as it now is.
fn seal(block: &mut [u8]) {
    block[148..156].fill(b' ');
    let sum: u32 = block[..512].iter().map(|byte| u32::from(*byte)).sum();
    block[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
}

fn padded(bytes: &[u8]) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    bytes.resize(bytes.len().next_multiple_of(512), 0);
    bytes
}

pub(super) fn pack(items: &[Item]) -> Vec<u8> {
    let mut archive = Vec::new();
    for Item(name, kind, body) in items {
        archive.extend_from_slice(&header(name, *kind, body.len() as u64));
        archive.extend_from_slice(&padded(body));
    }
    archive.resize(archive.len() + 1024, 0);
    archive
}

pub(super) fn blob(bytes: &[u8]) -> (String, Vec<u8>) {
    let hash = BlobHash::of(bytes).to_string();
    let name = format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4]);
    (name, bytes.to_vec())
}

/// The database and three blobs: one empty, one short, one over a block.
fn payloads() -> Vec<(String, Vec<u8>)> {
    vec![
        ("orch.db".to_owned(), vec![7; 600]),
        blob(b""),
        blob(b"abc"),
        blob(&[9; 1000]),
    ]
}

pub(super) fn manifest_of(files: &[(String, Vec<u8>)]) -> Vec<u8> {
    let rows: Vec<_> = files
        .iter()
        .map(|(name, body)| {
            json!({"name": name, "size": body.len(), "sha256": BlobHash::of(body).to_string()})
        })
        .collect();
    serde_json::to_vec(&json!({"kind": "full", "schema_version": 11, "files": rows})).unwrap()
}

fn directories(files: &[(String, Vec<u8>)]) -> Vec<String> {
    let mut names = BTreeSet::from(["blobs/", "blobs/sha256/", "repos/"].map(str::to_owned));
    for (name, _) in files.iter().filter(|(name, _)| name != "orch.db") {
        names.insert(name[..16].to_owned());
        names.insert(name[..19].to_owned());
    }
    names.into_iter().collect()
}

/// A whole packed backup, the manifest first.
fn backup() -> Vec<Item> {
    backup_of(payloads())
}

pub(super) fn backup_of(files: Vec<(String, Vec<u8>)>) -> Vec<Item> {
    let mut items = vec![Item("manifest.json".into(), b'0', manifest_of(&files))];
    items.extend(
        directories(&files)
            .into_iter()
            .map(|name| Item(name, b'5', Vec::new())),
    );
    items.extend(files.into_iter().map(|(name, body)| Item(name, b'0', body)));
    items
}

pub(super) fn position(items: &[Item], name: &str) -> usize {
    items.iter().position(|item| item.0 == name).unwrap()
}

pub(super) fn place(bytes: &[u8]) -> (tempfile::TempDir, ConfinedDir) {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join(NAME), bytes).unwrap();
    let dir = ConfinedDir::open(temp.path()).unwrap();
    (temp, dir)
}

fn run(bytes: &[u8]) -> Result<PackedBackup, String> {
    let (_temp, dir) = place(bytes);
    read(&dir, NAME.as_ref(), u64::MAX, 0).map_err(|error| error.to_string())
}

fn refusal(bytes: &[u8], reason: &str) {
    let error = run(bytes).expect_err(reason);
    assert!(error.contains(reason), "{reason}: {error}");
}

const UNOWED: &str = "does not owe, or one twice";
const TRUNCATED: &str = "packed archive is truncated";
const HEADER: &str = "not a narrow ustar header";
const TYPE: &str = "a link, a special file or an extension";
const END: &str = "end of the packed archive";
const DIFFERS: &str = "differs from the manifest in size or SHA-256";

#[test]
fn a_packed_backup_is_read_through_its_descriptor_and_nothing_is_written() {
    let items = backup();
    let bytes = pack(&items);
    let (temp, dir) = place(&bytes);
    let packed = read(&dir, NAME.as_ref(), u64::MAX, 0).unwrap();

    let names: Vec<_> = packed
        .manifest
        .files
        .iter()
        .map(|row| row.name.clone())
        .collect();
    let expected: Vec<_> = payloads().into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, expected);
    assert_eq!(packed.manifest.schema_version, 11);
    assert_eq!(packed.manifest_digest, BlobHash::of(&items[0].2));
    assert_eq!(packed.payload_bytes, 600 + 3 + 1000);
    assert_eq!(packed.file.metadata().unwrap().len(), bytes.len() as u64);

    assert_eq!(fs::read(temp.path().join(NAME)).unwrap(), bytes);
    assert_eq!(dir.list().unwrap(), [OsStr::new(NAME)]);
}

#[test]
fn members_after_the_manifest_may_come_in_any_order() {
    let mut items = backup();
    items[1..].reverse();
    assert!(run(&pack(&items)).is_ok());
}

#[test]
fn the_manifest_is_the_first_member() {
    let mut items = backup();
    items.swap(0, 1);
    refusal(&pack(&items), "manifest.json is not the first member");
    refusal(&pack(&[]), "manifest.json is not the first member");

    let mut items = backup();
    items[0].1 = b'5';
    refusal(&pack(&items), "manifest.json is not the first member");
}

#[test]
fn the_manifest_length_is_bounded_before_it_is_read() {
    let limit = admission::MAX_ARCHIVE_MANIFEST_BYTES as u64;
    refusal(
        &header("manifest.json", b'0', limit + 1),
        "archive byte limit",
    );
    // At the limit the length is admissible, and the file does not hold it.
    refusal(&header("manifest.json", b'0', limit), TRUNCATED);

    // A `pax` length is at least 8 GiB, so none may precede the manifest.
    let mut bytes = pax(&record("size=8589934592"));
    bytes.extend_from_slice(&header("manifest.json", b'0', 0));
    refusal(&bytes, "archive byte limit");
}

#[test]
fn the_manifest_is_admitted_before_any_payload_is_read() {
    let mut items = backup();
    let db = position(&items, "orch.db");
    items[db].2[0] ^= 1;
    let (_temp, dir) = place(&pack(&items));
    let error = read(&dir, NAME.as_ref(), 0, 0).err().unwrap().to_string();
    assert!(error.contains("insufficient free space"), "{error}");
    refusal(&pack(&items), DIFFERS);

    let mut items = backup();
    items[0].2 = b"{}".to_vec();
    refusal(&pack(&items), "not a full backup's manifest");
}

#[test]
fn each_payload_has_its_stated_size_and_digest() {
    for (name, _) in payloads() {
        let items = backup();
        let at = position(&items, &name);

        let mut longer = items.clone();
        longer[at].2.push(0);
        refusal(&pack(&longer), DIFFERS);

        if items[at].2.is_empty() {
            continue;
        }
        let mut shorter = items.clone();
        shorter[at].2.pop();
        refusal(&pack(&shorter), DIFFERS);

        let mut changed = items.clone();
        *changed[at].2.last_mut().unwrap() ^= 1;
        refusal(&pack(&changed), DIFFERS);
    }
}

#[test]
fn a_blob_is_stated_under_the_hash_that_names_it() {
    let mut files = payloads();
    files[2].1 = b"abd".to_vec();
    let mut items = backup();
    items[0].2 = manifest_of(&files);
    let at = position(&items, &files[2].0);
    items[at].2 = files[2].1.clone();
    refusal(&pack(&items), "stated under another hash");
}

#[test]
fn every_owed_member_is_there_exactly_once() {
    let items = backup();
    for at in 1..items.len() {
        let mut missing = items.clone();
        missing.remove(at);
        refusal(&pack(&missing), "lacks a member");

        let mut repeated = items.clone();
        repeated.push(items[at].clone());
        refusal(&pack(&repeated), UNOWED);
    }
    for extra in [
        Item("manifest.json".into(), b'0', items[0].2.clone()),
        Item("extra".into(), b'0', Vec::new()),
        Item("../orch.db".into(), b'0', Vec::new()),
        Item("/orch.db".into(), b'0', Vec::new()),
        Item("repos".into(), b'0', Vec::new()),
        Item("repos/x/".into(), b'5', Vec::new()),
        Item("blobs/sha256/00/".into(), b'5', Vec::new()),
        blob(b"not in the manifest").into(),
    ] {
        let mut with_extra = items.clone();
        with_extra.push(extra);
        refusal(&pack(&with_extra), UNOWED);
    }
}

#[test]
fn a_member_is_the_kind_the_layout_states() {
    let mut items = backup();
    let at = position(&items, "orch.db");
    items[at].1 = b'5';
    items[at].2.clear();
    refusal(&pack(&items), "is not the kind the layout states");

    let mut items = backup();
    let at = position(&items, "repos/");
    items[at].1 = b'0';
    refusal(&pack(&items), "is not the kind the layout states");

    let mut items = backup();
    let at = position(&items, "repos/");
    items[at].2 = vec![1];
    refusal(&pack(&items), "is not the kind the layout states");
}

#[test]
fn links_special_files_sparse_members_and_extensions_are_refused() {
    // Every other flag: links, devices, FIFOs, the old NUL flag, GNU sparse and
    // long names, and global records among them.
    for kind in (0..=u8::MAX).filter(|kind| !b"05x".contains(kind)) {
        let mut items = backup();
        let at = position(&items, "orch.db");
        items[at].1 = kind;
        refusal(&pack(&items), TYPE);
    }
}

#[test]
fn only_the_narrow_header_is_read() {
    let good = pack(&backup());
    type Edit = fn(&mut [u8]);
    let edits: [Edit; 11] = [
        |block| block[257..265].copy_from_slice(b"ustar  \0"),
        |block| block[263..265].copy_from_slice(b"01"),
        |block| block[345] = b'x',
        |block| block[124] = 0x80,
        |block| block[124..136].copy_from_slice(b"0000000000x\0"),
        |block| block[124..136].copy_from_slice(b"\0\0\0\0\0\0\0\0\0\0\0\0"),
        |block| block[124..136].copy_from_slice(b"       1130\0"),
        // The next three, the `tar` crate would read as a number.
        |block| block[124..136].copy_from_slice(b"+0000001130\0"),
        |block| block[124..136].copy_from_slice(b"0000001130\0x"),
        |block| block[124..136].copy_from_slice(b"000000001130"),
        // The v7 form, which has no magic.
        |block| block[257..265].fill(0),
    ];
    for edit in edits {
        let mut bytes = good.clone();
        edit(&mut bytes[..512]);
        seal(&mut bytes[..512]);
        refusal(&bytes, HEADER);
    }
    let mut bytes = good.clone();
    bytes[0] ^= 1;
    refusal(&bytes, HEADER);

    // The checksum field, which its own sum does not cover: a sign or a leading
    // blank before the right number.
    assert_eq!(good[148], b'0');
    for first in *b"+ " {
        let mut bytes = good.clone();
        bytes[148] = first;
        refusal(&bytes, HEADER);
    }
}

#[test]
fn the_checksum_sums_unsigned_bytes_and_ignored_fields_stay_ignored() {
    let mut bytes = pack(&backup());
    // The mode field, which the reader does not decode.
    bytes[100] = 0xff;
    seal(&mut bytes[..512]);
    assert!(run(&bytes).is_ok());

    // The same header summed with that byte as -1, as some old writers did.
    let unsigned = u32::from_str_radix(std::str::from_utf8(&bytes[148..154]).unwrap(), 8).unwrap();
    bytes[148..154].copy_from_slice(format!("{:06o}", unsigned - 256).as_bytes());
    refusal(&bytes, HEADER);
}

#[test]
fn a_cut_at_any_length_is_refused() {
    let bytes = pack(&backup());
    let (temp, dir) = place(&bytes);
    let file = fs::OpenOptions::new()
        .write(true)
        .open(temp.path().join(NAME))
        .unwrap();
    assert!(read(&dir, NAME.as_ref(), u64::MAX, 0).is_ok());
    for length in (0..bytes.len() as u64).rev() {
        file.set_len(length).unwrap();
        assert!(
            read(&dir, NAME.as_ref(), u64::MAX, 0).is_err(),
            "{length} of {}",
            bytes.len()
        );
    }
}

#[test]
fn only_zeros_up_to_one_record_follow_the_last_member() {
    let good = pack(&backup());
    let end = good.len() - 1024;
    for trailer in [1024, 1536, 10_240, 10_752] {
        let mut bytes = good.clone();
        bytes.resize(end + trailer, 0);
        assert!(run(&bytes).is_ok(), "{trailer}");
    }
    for trailer in [0, 512, 1023, 1025, 11_264] {
        let mut bytes = good.clone();
        bytes.resize(end + trailer, 0);
        assert!(run(&bytes).is_err(), "{trailer}");
    }
    for at in [end + 512, good.len() - 1] {
        let mut bytes = good.clone();
        bytes[at] = 1;
        refusal(&bytes, END);
    }
    // A second archive after the end marker is not read as part of the first.
    let mut bytes = good.clone();
    bytes.extend_from_slice(&good);
    refusal(&bytes, END);
}

/// A `pax` record set for the header that follows it.
fn pax(record: &str) -> Vec<u8> {
    let mut bytes = header("PaxHeaders/orch.db", b'x', record.len() as u64).to_vec();
    bytes.extend_from_slice(&padded(record.as_bytes()));
    bytes
}

fn record(body: &str) -> String {
    let mut length = body.len() + 2;
    while format!("{length} {body}\n").len() != length {
        length = format!("{length} {body}\n").len();
    }
    format!("{length} {body}\n")
}

fn first_member(bytes: &[u8]) -> Result<Member, String> {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    member(&file, 0, bytes.len() as u64)
        .map_err(|error| error.to_string())
        .map(Option::unwrap)
}

#[test]
fn a_length_past_the_octal_field_comes_from_one_pax_size_record() {
    let eight_gib = 1u64 << 33;
    for size in [eight_gib, u64::MAX] {
        let mut bytes = pax(&record(&format!("size={size}")));
        bytes.extend_from_slice(&header("orch.db", b'0', 0));
        let member = first_member(&bytes).unwrap();
        assert_eq!(member.name, "orch.db");
        assert_eq!(member.size, size);
        assert_eq!(member.data, 3 * 512);
    }

    let bad = |records: &str, next: u8, reason: &str| {
        let mut bytes = pax(records);
        bytes.extend_from_slice(&header("orch.db", next, 0));
        let error = first_member(&bytes).expect_err(records);
        assert!(error.contains(reason), "{records:?}: {error}");
    };
    let size = record(&format!("size={eight_gib}"));
    for records in [
        record(&format!("size={}", eight_gib - 1)),
        record("size=1"),
        record(&format!("size=+{eight_gib}")),
        record(&format!("path={eight_gib}")),
        format!("{size}{size}"),
        size.replacen("19", "20", 1),
        size.trim_end().to_owned(),
        // The `tar` crate would read these two: it stops at an empty line, and
        // takes a sign before the record length.
        format!("{size}\n"),
        format!("+20 size={eight_gib}\n"),
        String::new(),
        format!("{size}{}", " ".repeat(4096)),
    ] {
        bad(&records, b'0', "pax record");
    }
    bad(&size, b'5', "pax record");
    bad(&size, b'x', "pax record");

    let error = first_member(&pax(&size)).err().unwrap();
    assert!(error.contains(TRUNCATED), "{error}");

    // The end marker where the member's own header is due.
    let mut bytes = pax(&size);
    bytes.resize(bytes.len() + 1024, 0);
    let error = first_member(&bytes).expect_err("an end after a record");
    assert!(error.contains("pax record"), "{error}");

    // A record over the limit is refused before it is read: the file ends here.
    let error = first_member(&header("PaxHeaders/orch.db", b'x', 4097))
        .expect_err("a record over the limit");
    assert!(error.contains("pax record"), "{error}");
}

#[test]
fn the_name_of_an_x_header_is_not_read() {
    let eight_gib = 1u64 << 33;
    let size = record(&format!("size={eight_gib}"));
    // The first byte of the name field, made one that no UTF-8 name holds.
    let unreadable = |block: &mut [u8]| {
        block[0] = 0xff;
        seal(&mut block[..512]);
    };

    let mut bytes = pax(&size);
    unreadable(&mut bytes);
    bytes.extend_from_slice(&header("orch.db", b'0', 0));
    let member = first_member(&bytes).unwrap();
    assert_eq!(member.name, "orch.db");
    assert_eq!(member.size, eight_gib);

    // The member's own name is still read, without a record and after one.
    let mut own = header("orch.db", b'0', 0);
    unreadable(&mut own);
    for mut bytes in [Vec::new(), pax(&size)] {
        bytes.extend_from_slice(&own);
        let error = first_member(&bytes).expect_err("a name that is not UTF-8");
        assert!(error.contains(HEADER), "{error}");
    }

    // The rest of an `x` header is held to the profile: its format, its prefix,
    // its size field and its checksum.
    type Edit = fn(&mut [u8]);
    let edits: [Edit; 3] = [
        |block| block[263..265].copy_from_slice(b"01"),
        |block| block[345] = b'x',
        |block| block[124] = b' ',
    ];
    let mut good = pax(&size);
    unreadable(&mut good);
    good.extend_from_slice(&header("orch.db", b'0', 0));
    for edit in edits {
        let mut bytes = good.clone();
        edit(&mut bytes[..512]);
        seal(&mut bytes[..512]);
        let error = first_member(&bytes).expect_err("a malformed x header");
        assert!(error.contains(HEADER), "{error}");
    }
    let mut bytes = good.clone();
    bytes[0] = 0xfe;
    let error = first_member(&bytes).expect_err("an x header with a wrong checksum");
    assert!(error.contains(HEADER), "{error}");
}

#[test]
fn the_member_after_a_pax_length_starts_where_that_length_ends() {
    let eight_gib = 1u64 << 33;
    let mut start = pax(&record(&format!("size={eight_gib}")));
    start.extend_from_slice(&header("orch.db", b'0', 0));
    // A sparse file: the eight GiB between the two headers take no space.
    let next = start.len() as u64 + eight_gib;
    let length = next + 512;
    let file = tempfile::tempfile().unwrap();
    file.write_all_at(&start, 0).unwrap();
    file.write_all_at(&header("repos/", b'5', 0), next).unwrap();

    let long = member(&file, 0, length).unwrap().unwrap();
    assert_eq!(long.end(length).unwrap(), next);
    assert_eq!(member(&file, next, length).unwrap().unwrap().name, "repos/");
    // One block short of the stated length, the archive does not hold it.
    let error = long.end(next - 512).unwrap_err().to_string();
    assert!(error.contains(TRUNCATED), "{error}");
}

#[test]
fn a_pax_length_is_held_to_the_archive_and_to_the_manifest() {
    let items = backup();
    let at = position(&items, "orch.db");
    let before = pack(&items[..at]);
    let mut bytes = before[..before.len() - 1024].to_vec();
    bytes.extend_from_slice(&pax(&record("size=8589934592")));
    bytes.extend_from_slice(&header("orch.db", b'0', 0));
    bytes.resize(bytes.len() + 1024, 0);
    refusal(&bytes, DIFFERS);
}

#[test]
fn a_change_during_the_reading_is_refused() {
    let bytes = pack(&backup());
    for change in [bytes.len() as u64 + 512, bytes.len() as u64] {
        let (temp, dir) = place(&bytes);
        let path = temp.path().join(NAME);
        let error = read_then(&dir, NAME.as_ref(), u64::MAX, 0, || {
            let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.set_len(change).unwrap();
            file.set_modified(std::time::SystemTime::UNIX_EPOCH)
                .unwrap();
        })
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains("changed while it was read"), "{error}");
    }
}

#[test]
fn only_a_regular_file_that_is_no_link_is_opened() {
    use std::os::unix::fs::symlink;

    let bytes = pack(&backup());
    let (temp, dir) = place(&bytes);
    symlink(NAME, temp.path().join("link")).unwrap();
    fs::create_dir(temp.path().join("directory")).unwrap();
    fs::hard_link(temp.path().join(NAME), temp.path().join("second")).unwrap();
    nix::unistd::mkfifo(
        &temp.path().join("fifo"),
        nix::sys::stat::Mode::from_bits_truncate(0o600),
    )
    .unwrap();
    for (name, reason) in [
        ("link", "symbolic link refused"),
        ("directory", "not a regular file"),
        ("fifo", "not a regular file"),
        ("second", "multiple hard links"),
    ] {
        let error = read(&dir, name.as_ref(), u64::MAX, 0)
            .expect_err(name)
            .to_string();
        assert!(error.contains(reason), "{name}: {error}");
    }
}
