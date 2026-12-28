#![cfg(target_os = "linux")]

use super::*;
use crate::blob::{BlobReferences, DiskBlobStore};
use crate::sqlite::{ConnectionRole, Synchronous, migrations::migrate, open_connection, test_data};
use rusqlite::params;
use std::fs::{self, File};
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

const GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

fn written() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000)
}

struct Fixture {
    disk: DiskBlobStore,
    data: crate::data_dir::DataDir,
    temp: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let (temp, data) = test_data();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open synthetic writer connection");
        migrate(&data, &mut conn).expect("migrate synthetic database");
        drop(conn);
        let disk = DiskBlobStore::open(data.root()).expect("open synthetic object store");
        Self { disk, data, temp }
    }

    fn path(&self, hash: BlobHash) -> PathBuf {
        let hex = hash.to_string();
        self.temp
            .path()
            .join("data")
            .join("blobs/sha256")
            .join(&hex[..2])
            .join(&hex[2..4])
            .join(hex)
    }

    fn put(&self, bytes: &[u8]) -> BlobHash {
        let hash = self.disk.put(bytes).expect("publish synthetic bytes");
        File::options()
            .write(true)
            .open(self.path(hash))
            .expect("open published object")
            .set_modified(written())
            .expect("set synthetic clock");
        hash
    }

    fn aged(&self, now: SystemTime) -> Vec<BlobHash> {
        let mut scan = self.disk.scan_orphan_objects(now).expect("start inventory");
        let mut aged = Vec::new();
        while let Some(page) = scan.page().expect("read disk page") {
            aged.extend(page);
        }
        aged
    }

    fn candidates(&self, aged: Vec<BlobHash>) -> Vec<BlobHash> {
        let conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open synthetic reader connection");
        let tx = conn.unchecked_transaction().expect("start read snapshot");
        finish(RegistrationCheck::new(&tx, aged))
    }
}

fn finish(mut check: RegistrationCheck<'_, '_>) -> Vec<BlobHash> {
    loop {
        if let Some(candidates) = check.step().expect("compare registration page") {
            return candidates;
        }
    }
}

#[test]
fn grace_boundary_and_future_clock_keep_recent_objects() {
    let f = Fixture::new();
    let hash = f.put(b"published but never registered");
    for now in [
        written() - Duration::from_secs(1),
        written() + GRACE - Duration::from_nanos(1),
    ] {
        assert!(f.candidates(f.aged(now)).is_empty());
        assert!(f.path(hash).is_file());
    }
    assert_eq!(f.candidates(f.aged(written() + GRACE)), [hash]);
    assert_eq!(
        f.disk.get(&hash).expect("object is retained"),
        b"published but never registered"
    );
}

#[test]
fn ignores_wrong_shards_links_special_names_and_keeps_advancing() {
    let f = Fixture::new();
    let hash = f.put(b"correct shard");
    let root = f.path(hash);
    let shard = root.parent().expect("object shard");
    for i in 0..259 {
        fs::write(shard.join(format!("unrelated-{i}")), b"other").expect("create ignored entry");
    }
    let other = "f".repeat(64);
    fs::write(shard.join(&other), b"wrong shard").expect("create mismatched object name");
    File::set_modified(&File::open(shard.join(&other)).expect("open"), written()).expect("age");
    let held_hash = f.put(b"linked object");
    let held_path = f.path(held_hash);
    fs::hard_link(&held_path, f.temp.path().join("alias")).expect("create second link");
    let link = format!("{}{}", &hash.to_string()[..4], "f".repeat(60));
    symlink(&root, shard.join(&link)).expect("create canonical symlink name");
    let mut scan = f
        .disk
        .scan_orphan_objects(written() + GRACE)
        .expect("start inventory");
    let mut observed = Vec::new();
    let mut pages = 0;
    while let Some(page) = scan.page().expect("read disk page") {
        observed.extend(page);
        pages += 1;
    }
    assert!(pages >= 3, "ignored entries consume the listing budget");
    assert_eq!(
        observed,
        [hash],
        "only the canonical single-link object is eligible"
    );
    assert!(held_path.is_file());
    assert!(
        fs::symlink_metadata(shard.join(link))
            .expect("link was retained")
            .is_symlink()
    );
}

#[test]
fn a_late_cross_project_registration_makes_the_previous_snapshot_stale() {
    let f = Fixture::new();
    let bytes = b"one hash shared across projects";
    let hash = f.put(bytes);
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open synthetic writer");
    let seed = writer
        .unchecked_transaction()
        .expect("start synthetic seed");
    for n in 0..PROJECT_STEPS {
        seed.execute(
            "INSERT INTO blobs(project_id,sha256,size,storage_location,created_at) VALUES (?1,?2,1,'disk',0)",
            params![format!("seed-{n}"), format!("{n:064x}")],
        ).expect("seed unrelated registrations");
    }
    seed.commit().expect("commit seed rows");
    let reader = open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open synthetic reader");
    let snapshot = reader.unchecked_transaction().expect("start snapshot");
    let mut check = RegistrationCheck::new(&snapshot, f.aged(written() + GRACE));
    assert!(check.step().expect("compare first page").is_none());

    let registration = writer.unchecked_transaction().expect("start registration");
    BlobReferences::register_published(
        &registration,
        "zz-another-project",
        &hash,
        bytes.len() as i64,
        0,
    )
    .expect("register the observed file in a different project");
    registration.commit().expect("settle registration");
    assert_eq!(
        finish(check),
        [hash],
        "old snapshot has no future removal authority"
    );
    drop(snapshot);

    assert!(f.candidates(f.aged(written() + GRACE)).is_empty());
    assert_eq!(
        f.disk.get(&hash).expect("re-registered bytes survive"),
        bytes
    );
}

#[test]
fn rollback_of_publication_registration_preserves_candidate_and_bytes() {
    let f = Fixture::new();
    let bytes = b"orphaned by rollback";
    let hash = f.put(bytes);
    let conn = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open synthetic writer");
    let attempted = conn.unchecked_transaction().expect("start registration");
    BlobReferences::register_published(&attempted, "rolled-back", &hash, bytes.len() as i64, 0)
        .expect("write registration before rollback");
    let visible: i64 = attempted
        .query_row(
            "SELECT count(*) FROM blobs WHERE project_id=?1 AND sha256=?2",
            params!["rolled-back", hash.to_string()],
            |row| row.get(0),
        )
        .expect("count uncommitted registration");
    assert_eq!(visible, 1);
    attempted.rollback().expect("roll back registration");
    assert_eq!(f.candidates(f.aged(written() + GRACE)), [hash]);
    assert_eq!(
        f.disk
            .get(&hash)
            .expect("rolled-back publication remains readable"),
        bytes
    );
}

#[test]
fn layout_and_registration_errors_do_not_produce_candidates() {
    let f = Fixture::new();
    let hash = f.put(b"still present after failed comparison");
    let invalid = rusqlite::Connection::open_in_memory().expect("empty synthetic database");
    let tx = invalid
        .unchecked_transaction()
        .expect("start snapshot without blobs table");
    assert!(RegistrationCheck::new(&tx, vec![hash]).step().is_err());

    let root = f.temp.path().join("data").join("blobs/sha256");
    let moved = f.temp.path().join("data").join("blobs/moved");
    fs::rename(&root, &moved).expect("move synthetic object directory");
    fs::create_dir(&root).expect("replace synthetic object directory");
    assert!(f.disk.scan_orphan_objects(written() + GRACE).is_err());
    let hex = hash.to_string();
    assert_eq!(
        fs::read(moved.join(&hex[..2]).join(&hex[2..4]).join(hex)).expect("read retained object"),
        b"still present after failed comparison"
    );
}
