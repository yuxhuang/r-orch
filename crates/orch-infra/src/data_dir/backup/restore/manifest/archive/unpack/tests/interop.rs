//! R113: archives that other tools wrote, read by this reader. The bytes are
//! committed, so the proof starts no process and is the same on every host.
//!
//! Each holds one synthetic backup. From a folder with that layout, `members`
//! naming its members one a line, `manifest.json` first:
//!
//! ```text
//! tar --format=ustar --no-recursion --owner=0 --group=0 --numeric-owner \
//!     --mtime=@0 -cf gnu-tar-ustar.tar -T members                     (GNU tar 1.35)
//! bsdtar --format ustar -n --uid 0 --gid 0 --uname '' --gname '' \
//!     -cf libarchive-ustar.tar -T members                   (bsdtar, libarchive 3.7.7)
//! ```
//!
//! The two refused ones are the GNU command with `--format=gnu`, and with
//! `--format=posix --pax-option=exthdr.name=%d/PaxHeaders/%f`.
use super::*;

/// The manifest the tools packed, byte for byte. Its keys are in an order that
/// [`manifest_of`] does not write, so the reader cannot lean on that one.
const PACKED_MANIFEST: &str = concat!(
    r#"{"kind":"full","schema_version":11,"files":["#,
    r#"{"name":"orch.db","size":600,"#,
    r#""sha256":"f2cad051347564e8a013020d82fb1d3861158c2cd3f4b0d00dede6e0501ba650"},"#,
    r#"{"name":"blobs/sha256/e3/b0/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","#,
    r#""size":0,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},"#,
    r#"{"name":"blobs/sha256/ba/78/ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad","#,
    r#""size":3,"sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},"#,
    r#"{"name":"blobs/sha256/6d/4e/6d4e00f20563d9c06310b5d44777796b5d4a6ca60fbc86f6349a6ef1d6718995","#,
    r#""size":1000,"sha256":"6d4e00f20563d9c06310b5d44777796b5d4a6ca60fbc86f6349a6ef1d6718995"}]}"#,
);

/// What each tool was given, stated here and not read back from its archive.
fn given() -> Vec<Item> {
    let mut items = backup_of(vec![
        ("orch.db".to_owned(), database(11)),
        blob(b""),
        blob(b"abc"),
        blob(&[9; 1000]),
    ]);
    items[0].2 = PACKED_MANIFEST.into();
    items
}

/// The reader takes `bytes`, and unpacks from them exactly what was packed.
fn unpacks_to_what_was_given(bytes: &[u8]) {
    let (_source, dir) = place(bytes);
    let read = super::super::super::read(&dir, NAME.as_ref(), u64::MAX, 0)
        .expect("read the other tool's archive");
    assert_eq!(
        read.manifest_digest,
        BlobHash::of(PACKED_MANIFEST.as_bytes())
    );

    let parent = Parent::new();
    let unpacked = run(bytes, &parent).expect("unpack the other tool's archive");
    assert_eq!(tree(&parent.scratch()), stated(&given()));
    unpacked.scratch.discard().expect("discard the scratch");
    parent.is_as_before();
}

#[test]
fn an_archive_that_gnu_tar_wrote_unpacks_to_what_it_was_given() {
    unpacks_to_what_was_given(include_bytes!("fixtures/gnu-tar-ustar.tar"));
}

#[test]
fn an_archive_that_libarchive_wrote_unpacks_to_what_it_was_given() {
    unpacks_to_what_was_given(include_bytes!("fixtures/libarchive-ustar.tar"));
}

#[test]
fn the_default_format_of_gnu_tar_is_refused_and_leaves_nothing() {
    refusal(
        include_bytes!("fixtures/gnu-tar-default.tar"),
        "not a narrow ustar header",
    );
}

#[test]
fn the_posix_format_of_gnu_tar_with_its_time_records_is_refused_and_leaves_nothing() {
    refusal(
        include_bytes!("fixtures/gnu-tar-posix.tar"),
        "not the one size record",
    );
}
