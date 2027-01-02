//! R108 name/set checks, and the restore's read-only verification over them. No
//! restore or manifest parsing is activated here.
use super::{
    DataDirError,
    confined::{ConfinedDir, FileAccess},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    os::unix::ffi::OsStrExt,
};

#[allow(dead_code, reason = "no backup calls this until T23 connects one")]
pub(crate) mod admission;
#[allow(dead_code, reason = "no restore calls this until T23 connects one")]
pub(crate) mod restore;
#[allow(dead_code, reason = "no restore calls this until T23 connects one")]
pub(crate) mod workspaces;

fn invalid() -> DataDirError {
    DataDirError::InvalidLocation(
        "backup inventory does not match the 1.1 layout or manifest".into(),
    )
}

fn hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn blob_name(name: &str) -> bool {
    // Bound the split before allocating, even for hostile manifest text.
    if name.len() != 83 {
        return false;
    }
    let parts: Vec<_> = name.split('/').collect();
    matches!(parts.as_slice(), ["blobs", "sha256", ab, cd, hash]
        if hex(hash, 64) && *ab == &hash[..2] && *cd == &hash[2..4])
}

fn fixed_entries(dir: &ConfinedDir, expected: &[&str]) -> Result<(), DataDirError> {
    let mut expected: Vec<_> = expected.iter().map(std::ffi::OsString::from).collect();
    expected.sort();
    if dir.list()? != expected {
        return Err(invalid());
    }
    Ok(())
}

/// Check a full 1.1 backup's file inventory. Manifest names are data only:
/// `orch.db` and blob file names, excluding the manifest itself and directories.
/// Only fixed names and validated listing results select descriptor operations.
///
/// This does not parse a manifest, verify sizes/hashes or database contents, or
/// establish restore eligibility; `restore::verify` does the sizes, hashes and
/// schema. Database-only migration copies are not full backups and are outside
/// this helper. The caller must keep the tree stable;
/// a listing is not a snapshot or protection against same-user replacement.
pub fn validate_backup_inventory(
    root: &ConfinedDir,
    manifest_names: &[String],
) -> Result<(), DataDirError> {
    let mut expected = BTreeSet::new();
    for name in manifest_names {
        if (name != "orch.db" && !blob_name(name)) || !expected.insert(name.as_str()) {
            return Err(invalid());
        }
    }
    fixed_entries(root, &["manifest.json", "orch.db", "blobs", "repos"])?;
    root.check_file("manifest.json", FileAccess::Untrusted)?;
    root.check_file("orch.db", FileAccess::Untrusted)?;
    fixed_entries(&root.open_dir("repos")?, &[])?;
    let blobs = root.open_dir("blobs")?;
    fixed_entries(&blobs, &["sha256"])?;
    let hashes = blobs.open_dir("sha256")?;
    let mut listed = BTreeSet::from(["orch.db".to_owned()]);
    for ab in hashes.list()? {
        let ab = ab
            .to_str()
            .filter(|name| hex(name, 2))
            .ok_or_else(invalid)?;
        let first = hashes.open_dir(ab)?;
        for cd in first.list()? {
            let cd = cd
                .to_str()
                .filter(|name| hex(name, 2))
                .ok_or_else(invalid)?;
            let second = first.open_dir(cd)?;
            for hash in second.list()? {
                let hash = hash
                    .to_str()
                    .filter(|name| hex(name, 64))
                    .ok_or_else(invalid)?;
                if &hash[..2] != ab || &hash[2..4] != cd {
                    return Err(invalid());
                }
                second.check_file(hash, FileAccess::Untrusted)?;
                listed.insert(format!("blobs/sha256/{ab}/{cd}/{hash}"));
            }
        }
    }
    if !listed.iter().map(String::as_str).eq(expected) {
        return Err(invalid());
    }
    Ok(())
}

/// Check each entry as it is yielded, without collecting the directory. The
/// callback never sees the first entry beyond the expected count.
fn match_entries(
    dir: &ConfinedDir,
    count: usize,
    visit: impl FnMut(&OsStr) -> Result<(), DataDirError>,
) -> Result<(), DataDirError> {
    let mut entries = dir.entries()?;
    match_names(
        entries
            .iter()
            .map(|entry| entry.map_err(std::io::Error::from)),
        count,
        |entry| OsStr::from_bytes(entry.file_name().to_bytes()),
        visit,
    )
}

fn match_names<T>(
    entries: impl Iterator<Item = std::io::Result<T>>,
    mut remaining: usize,
    name: impl Fn(&T) -> &OsStr,
    mut visit: impl FnMut(&OsStr) -> Result<(), DataDirError>,
) -> Result<(), DataDirError> {
    for entry in entries {
        let entry = entry?;
        let name = name(&entry);
        if name == "." || name == ".." {
            continue;
        }
        remaining = remaining.checked_sub(1).ok_or_else(invalid)?;
        visit(name)?;
    }
    if remaining == 0 {
        Ok(())
    } else {
        Err(invalid())
    }
}

pub(crate) fn match_fixed(dir: &ConfinedDir, names: &[&str]) -> Result<(), DataDirError> {
    let mut expected: BTreeSet<_> = names.iter().map(OsStr::new).collect();
    match_entries(dir, names.len(), |name| {
        expected.remove(name).then_some(()).ok_or_else(invalid)
    })
}

/// Bound verification of a freshly produced backup by its declared inventory,
/// including only shard directories needed by the declared blobs. Manifest
/// names select comparisons only. Open operations use observed names.
pub(crate) fn validate_produced_inventory<'a>(
    root: &ConfinedDir,
    manifest_names: impl IntoIterator<Item = &'a str>,
) -> Result<(), DataDirError> {
    match_fixed(root, &["manifest.json", "orch.db", "blobs", "repos"])?;
    root.check_file("manifest.json", FileAccess::Untrusted)?;
    validate_payload_inventory(root, manifest_names)
}

/// Check the database, blob tree and empty repositories common to backups
/// and staged full restores. Each caller checks its own top-level layout.
fn validate_payload_inventory<'a>(
    root: &ConfinedDir,
    manifest_names: impl IntoIterator<Item = &'a str>,
) -> Result<(), DataDirError> {
    let mut expected: BTreeMap<&str, BTreeMap<&str, BTreeSet<&str>>> = BTreeMap::new();
    let mut database = false;
    for name in manifest_names {
        if name == "orch.db" {
            if std::mem::replace(&mut database, true) {
                return Err(invalid());
            }
        } else if blob_name(name) {
            let hash = &name[name.len() - 64..];
            if !expected
                .entry(&hash[..2])
                .or_default()
                .entry(&hash[2..4])
                .or_default()
                .insert(hash)
            {
                return Err(invalid());
            }
        } else {
            return Err(invalid());
        }
    }
    if !database {
        return Err(invalid());
    }
    root.check_file("orch.db", FileAccess::Untrusted)?;
    match_fixed(&root.open_dir("repos")?, &[])?;
    let blobs = root.open_dir("blobs")?;
    match_fixed(&blobs, &["sha256"])?;
    let hashes = blobs.open_dir("sha256")?;
    match_entries(&hashes, expected.len(), |ab| {
        let mut children = expected
            .remove(ab.to_str().ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        let first = hashes.open_dir(ab)?;
        match_entries(&first, children.len(), |cd| {
            let mut leaves = children
                .remove(cd.to_str().ok_or_else(invalid)?)
                .ok_or_else(invalid)?;
            let second = first.open_dir(cd)?;
            match_entries(&second, leaves.len(), |hash| {
                if !leaves.remove(hash.to_str().ok_or_else(invalid)?) {
                    return Err(invalid());
                }
                second.check_file(hash, FileAccess::Untrusted)?;
                Ok(())
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn produced_inventory_stops_at_the_first_surplus_or_unexpected_entry() {
        use std::cell::Cell;

        let pulled = Cell::new(0);
        let visited = Cell::new(0);
        let entries = [".", "..", "orch.db", "surplus", "must not be read"];
        let result = match_names(
            entries.into_iter().map(|name| {
                pulled.set(pulled.get() + 1);
                assert_ne!(name, "must not be read");
                Ok(name)
            }),
            1,
            |name| OsStr::new(*name),
            |_| {
                visited.set(visited.get() + 1);
                Ok(())
            },
        );
        assert!(result.is_err());
        assert_eq!(pulled.get(), 4);
        assert_eq!(visited.get(), 1);
        assert!(
            match_names(
                ["unexpected", "must not be read"].into_iter().map(|name| {
                    assert_ne!(name, "must not be read");
                    Ok(name)
                }),
                2,
                |name| OsStr::new(*name),
                |_| Err(invalid()),
            )
            .is_err()
        );
    }

    #[test]
    fn produced_inventory_only_allows_shards_with_declared_payloads() {
        let (_temp, root) = fixture();
        let hash = "abcd0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab";
        let leaf = root
            .open_dir("blobs")
            .unwrap()
            .open_dir("sha256")
            .unwrap()
            .create_dir("ab")
            .unwrap()
            .create_dir("cd")
            .unwrap();
        let name = format!("blobs/sha256/ab/cd/{hash}");
        leaf.create_file(hash).unwrap();
        assert!(validate_produced_inventory(&root, ["orch.db", &name]).is_ok());
        assert!(validate_produced_inventory(&root, ["orch.db", &name, &name]).is_err());
        assert!(validate_produced_inventory(&root, ["orch.db"]).is_err());
        leaf.create_file(format!("abcd{}", "0".repeat(60))).unwrap();
        assert!(validate_produced_inventory(&root, ["orch.db", &name]).is_err());
    }

    fn fixture() -> (tempfile::TempDir, ConfinedDir) {
        let temp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(temp.path()).unwrap();
        root.create_file("manifest.json").unwrap();
        root.create_file("orch.db").unwrap();
        root.create_dir("repos").unwrap();
        root.create_dir("blobs")
            .unwrap()
            .create_dir("sha256")
            .unwrap();
        (temp, root)
    }

    fn names() -> Vec<String> {
        vec!["orch.db".into()]
    }

    #[test]
    fn empty_repositories_and_blob_tree_are_valid() {
        let (_temp, root) = fixture();
        validate_backup_inventory(&root, &names()).unwrap();
    }

    #[test]
    fn missing_and_unexpected_inventory_entries_are_refused() {
        for missing in ["manifest.json", "orch.db", "repos", "blobs"] {
            let (temp, root) = fixture();
            let path = temp.path().join(missing);
            if path.is_dir() {
                std::fs::remove_dir_all(path).unwrap();
            } else {
                std::fs::remove_file(path).unwrap();
            }
            assert!(
                validate_backup_inventory(&root, &names()).is_err(),
                "{missing}"
            );
        }
        for directory in ["", "repos", "blobs", "blobs/sha256"] {
            let (temp, root) = fixture();
            std::fs::write(temp.path().join(directory).join("unexpected"), b"synthetic").unwrap();
            assert!(
                validate_backup_inventory(&root, &names()).is_err(),
                "{directory}"
            );
        }
    }

    #[test]
    fn manifest_duplicates_invalid_names_and_set_differences_are_refused() {
        let (_temp, root) = fixture();
        for invalid in [
            "../outside-canary",
            "/outside-canary",
            "a\0b",
            "",
            ".",
            "..",
            "manifest.json",
            "repos",
            "blobs/events/ab/file",
            "orch.db/",
            "orch.db\\x",
        ] {
            let mut manifest = names();
            manifest.push(invalid.into());
            assert!(
                validate_backup_inventory(&root, &manifest).is_err(),
                "{invalid:?}"
            );
        }
        assert!(validate_backup_inventory(&root, &[]).is_err());
        assert!(validate_backup_inventory(&root, &["orch.db".into(), "orch.db".into()]).is_err());
    }

    #[test]
    fn blob_names_must_match_their_shards_and_manifest() {
        let (_temp, root) = fixture();
        let hash = "abcd0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab";
        let leaf = root
            .open_dir("blobs")
            .unwrap()
            .open_dir("sha256")
            .unwrap()
            .create_dir("ab")
            .unwrap()
            .create_dir("cd")
            .unwrap();
        leaf.create_file(hash).unwrap();
        let mut manifest = names();
        let name = format!("blobs/sha256/ab/cd/{hash}");
        manifest.push(name.clone());
        validate_backup_inventory(&root, &manifest).unwrap();
        let mut duplicate = manifest.clone();
        duplicate.push(name.clone());
        assert!(validate_backup_inventory(&root, &duplicate).is_err());
        assert!(validate_backup_inventory(&root, &names()).is_err());
        for bad in [
            name.to_uppercase(),
            name.replace("/ab/", "/aa/"),
            name.replace("/cd/", "/00/"),
            format!("{name}/extra"),
        ] {
            assert!(validate_backup_inventory(&root, &["orch.db".into(), bad]).is_err());
        }
        leaf.remove_file(hash).unwrap();
        assert!(validate_backup_inventory(&root, &manifest).is_err());
        leaf.create_file("wrong").unwrap();
        assert!(validate_backup_inventory(&root, &names()).is_err());
    }

    #[test]
    fn invalid_listed_shards_and_misplaced_hashes_are_refused() {
        for shard in ["a", "AB", "gg", "a\\b"] {
            let (_temp, root) = fixture();
            root.open_dir("blobs")
                .unwrap()
                .open_dir("sha256")
                .unwrap()
                .create_dir(shard)
                .unwrap();
            assert!(validate_backup_inventory(&root, &names()).is_err());
        }
        let (_temp, root) = fixture();
        let leaf = root
            .open_dir("blobs")
            .unwrap()
            .open_dir("sha256")
            .unwrap()
            .create_dir("ab")
            .unwrap()
            .create_dir("cd")
            .unwrap();
        leaf.create_file("0".repeat(64)).unwrap();
        assert!(validate_backup_inventory(&root, &names()).is_err());
    }

    #[test]
    fn inventory_links_special_files_and_non_utf8_names_are_refused() {
        use std::os::unix::{ffi::OsStrExt, fs::symlink};
        let (temp, root) = fixture();
        root.remove_file("orch.db").unwrap();
        symlink("absent-canary", temp.path().join("orch.db")).unwrap();
        assert!(validate_backup_inventory(&root, &names()).is_err());
        std::fs::remove_file(temp.path().join("orch.db")).unwrap();
        root.create_dir("orch.db").unwrap();
        assert!(validate_backup_inventory(&root, &names()).is_err());
        let (_temp, root) = fixture();
        root.create_file(std::ffi::OsStr::from_bytes(b"\xff"))
            .unwrap();
        assert!(validate_backup_inventory(&root, &names()).is_err());
    }
}
