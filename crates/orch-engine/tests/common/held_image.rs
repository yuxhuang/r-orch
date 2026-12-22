//! The held-launch helper image the engine fixtures launch from: the `orch`
//! binary built beside the running test executable.
//!
//! nextest runs each test in its own process, so copying that binary per fixture
//! writes it once per test or more. One private read-only copy is published per
//! target directory instead. The build output itself is not used: under a 002
//! umask it is group-writable, which the held process manager refuses, and its
//! owner can write through any link to it.

use std::fs::{self, File, Permissions};
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

const MISSING: &str = "build actual bootstrap with cargo build -p orch-cli --bin orch";

/// The shared image, for a fixture that only opens and runs it. Every test of
/// the target directory sees this one file: never write, chmod or copy over it.
/// A test that needs an inode of its own must make its own copy and say why.
pub(crate) fn shared() -> PathBuf {
    static IMAGE: OnceLock<PathBuf> = OnceLock::new();
    IMAGE
        .get_or_init(|| {
            let test = std::env::current_exe().unwrap();
            publish(&test.parent().unwrap().parent().unwrap().join("orch"))
        })
        .clone()
}

/// Gives a fixture its own name for the shared image, replacing an earlier one.
/// A symbolic link rather than a hard link: the fixture root and the target
/// directory can be on different filesystems.
pub(crate) fn place(path: &Path) {
    match fs::remove_file(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => panic!("{path:?}: {error}"),
        _ => symlink(shared(), path).unwrap(),
    }
}

/// Copies `source` into a private directory beside it, unless the copy there is
/// already of this build. The lock makes concurrent test processes wait for one
/// copy instead of each writing their own.
pub(crate) fn publish(source: &Path) -> PathBuf {
    let built = fs::metadata(source).unwrap_or_else(|error| panic!("{MISSING}: {error}"));
    assert!(built.is_file(), "{MISSING}");
    let directory = source.with_file_name("held-image-for-tests");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&directory)
        .unwrap();
    let meta = fs::symlink_metadata(&directory).unwrap();
    assert!(
        meta.is_dir() && meta.uid() == built.uid() && meta.mode() & 0o077 == 0,
        "the held image directory must be private: {directory:?}"
    );
    let lock = File::create(directory.join("lock")).unwrap();
    lock.lock().unwrap();

    // The copy carries its source's modification time, so a rebuilt binary
    // no longer matches and is published again.
    let image = directory.join("orch");
    let modified = built.modified().unwrap();
    let current = fs::symlink_metadata(&image).is_ok_and(|meta| {
        meta.is_file()
            && meta.uid() == built.uid()
            && meta.mode() & 0o7777 == 0o500
            && meta.len() == built.len()
            && meta.modified().is_ok_and(|time| time == modified)
    });
    if !current {
        // Built under another name and renamed, so a reader never sees a part.
        let staged = directory.join("staged");
        if let Err(error) = fs::remove_file(&staged) {
            assert_eq!(error.kind(), ErrorKind::NotFound, "{staged:?}: {error}");
        }
        fs::copy(source, &staged).unwrap();
        fs::set_permissions(&staged, Permissions::from_mode(0o500)).unwrap();
        File::open(&staged).unwrap().set_modified(modified).unwrap();
        fs::rename(&staged, &image).unwrap();
    }
    image
}
