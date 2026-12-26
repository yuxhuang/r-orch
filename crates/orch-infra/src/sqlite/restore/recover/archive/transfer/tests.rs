use super::super::record::Identity;
use super::{
    super::{
        record::BootId,
        resume::{resume, resume_at},
        tests::{Import, STAGING, digest, directory, file, identity},
    },
    *,
};
use crate::{
    data_dir::{DataDir, Holder, LockKind, stopped::tests::snapshot},
    sqlite::{migrations::SCHEMA_VERSION, restore::marker::NAME},
};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::json;
use std::{fs, io, path::PathBuf};

const BLOB: &[u8] = b"archive transfer fixture";

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: 7,
        started_at: "2026-01-02T00:00:00Z".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}

fn blob_path() -> PathBuf {
    let hash = digest(BLOB);
    PathBuf::from(format!(
        "blobs/sha256/{}/{}/{hash}",
        &hash[..2],
        &hash[2..4]
    ))
}

fn fixture() -> Import {
    let mut import = Import::new();
    let root = import.root();
    let staging = root.join(STAGING);
    let input = import.scratch().join("input");
    let blob_path = blob_path();
    let blob_hash = digest(BLOB);

    fs::remove_file(root.join("orch.db")).unwrap();
    fs::remove_file(input.join("orch.db")).unwrap();
    fs::rename(root.join("generation"), staging.join("generation")).unwrap();
    for name in ["blobs", "repos", "spool"] {
        let archived = root
            .join("backups")
            .join(import.marker.common().pre_restore_directory())
            .join(name);
        fs::remove_dir(archived).unwrap();
        let live = root.join(name);
        fs::remove_dir_all(&live).unwrap();
        directory(&live);
        file(&live.join("old"), name.as_bytes(), 0o600);
        directory(&staging.join(name));
    }
    // Both databases hold the same rows. The destination binding is the
    // independently identifiable, permitted change to the staged fixture.
    let make_database = |path: &Path, project: &str| {
        let db = Connection::open(path).unwrap();
        db.pragma_update(None, "user_version", u32::try_from(SCHEMA_VERSION).unwrap())
            .unwrap();
        db.execute_batch(
            "CREATE TABLE attachments(id INTEGER PRIMARY KEY, blob TEXT);
             CREATE TABLE destination(path TEXT);",
        )
        .unwrap();
        for id in [1, 2] {
            db.execute(
                "INSERT INTO attachments VALUES (?1, ?2)",
                params![id, blob_hash],
            )
            .unwrap();
        }
        db.execute("INSERT INTO destination VALUES (?1)", [project])
            .unwrap();
        db.close().unwrap();
        fs::read(path).unwrap()
    };
    let source = make_database(&input.join("orch.db"), "invented source");
    let destination = make_database(&staging.join("orch.db"), "invented destination");
    for parent in [&input, &staging] {
        let path = parent.join(&blob_path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        file(&path, BLOB, 0o600);
    }
    let manifest = serde_json::to_vec(&json!({
        "kind": "full",
        "schema_version": SCHEMA_VERSION,
        "files": [
            {"name": "orch.db", "size": source.len(), "sha256": digest(&source)},
            {"name": blob_path, "size": BLOB.len(), "sha256": blob_hash},
        ],
    }))
    .unwrap();
    file(&input.join("manifest.json"), &manifest, 0o600);
    let mut marker: serde_json::Value =
        serde_json::from_slice(&import.marker.encode().unwrap()).unwrap();
    marker["manifest_sha256"] = json!(digest(&manifest));
    marker["database_sha256"] = json!(digest(&destination));
    import.marker = ArchiveMarker::decode(&serde_json::to_vec(&marker).unwrap()).unwrap();
    import.stand(&import.marker);
    import.data = DataDir::acquire(&import.base.join("elsewhere"), &holder()).unwrap();
    import
}

fn restart(import: &Import) -> Resumed {
    resume(
        &import.root(),
        &holder(),
        &import.data_home,
        &import.project,
    )
    .unwrap()
    .unwrap()
}

fn installed(import: &Import) -> impl PartialEq + std::fmt::Debug + use<> {
    let root = import.root();
    let backup = root
        .join("backups")
        .join(import.marker.common().pre_restore_directory());
    let live = fs::read(root.join("orch.db")).unwrap();
    let generation = fs::read_to_string(root.join("generation")).unwrap();
    let blob = fs::read(root.join(blob_path())).unwrap();
    assert_eq!(digest(&live), import.marker.common().database_sha256);
    assert_eq!(generation, import.marker.common().generation);
    assert_eq!(blob, BLOB);
    assert!(root.join(STAGING).read_dir().unwrap().next().is_none());
    for name in ["blobs", "repos", "spool"] {
        assert_eq!(
            fs::read(backup.join(name).join("old")).unwrap(),
            name.as_bytes()
        );
    }
    assert!(!root.join("orch.db-wal").exists());
    assert!(!root.join("orch.db-shm").exists());
    assert_eq!(
        fs::read(root.join(NAME)).unwrap(),
        import.marker.encode().unwrap()
    );
    assert!(!import.record_entry().exists());
    assert!(!import.pointer_entry().exists());

    // An independent reader opens copies after the transfer check returns.
    let copies = tempfile::tempdir().unwrap();
    let source = import.scratch().join("input/orch.db");
    let rows = |path: &Path, name: &str, path_value: &str| {
        let copy = copies.path().join(name);
        fs::copy(path, &copy).unwrap();
        let db = Connection::open_with_flags(copy, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        assert_eq!(
            db.query_row("SELECT path FROM destination", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            path_value
        );
        db.prepare("SELECT id, blob FROM attachments ORDER BY id")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let live_rows = rows(&root.join("orch.db"), "live.db", "invented destination");
    assert_eq!(live_rows, rows(&source, "source.db", "invented source"));
    assert_eq!(live_rows, [(1, digest(&blob)), (2, digest(&blob))]);
    (live_rows, blob, live, generation)
}

fn step_name(import: &Import, step: Step<'_>) -> (&'static str, &'static str) {
    match step {
        Step::Move(Phase::Out, name) => ("out", name),
        Step::Move(Phase::In, name) => ("in", name),
        Step::Sync(fd) => {
            let root = import.root();
            let synced = Identity::of(&nix::sys::stat::fstat(fd).unwrap());
            let replaced = root
                .join("backups")
                .join(import.marker.common().pre_restore_directory());
            for (name, path) in [
                ("root", root.clone()),
                ("replaced", replaced),
                ("staging", root.join(STAGING)),
            ] {
                if synced == identity(&path) {
                    return ("sync", name);
                }
            }
            panic!("unexpected sync: {synced:?}");
        }
        _ => panic!("transfer must keep the existing marker"),
    }
}

#[test]
fn every_member_move_and_sync_resumes_to_the_same_rows_and_blobs() {
    let control = fixture();
    let mut trace = Vec::new();
    let handed = finish_at(
        restart(&control),
        &control.data_home,
        &control.project,
        || {},
        &mut |step| {
            trace.push(step_name(&control, step));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(handed.layout.route, Route::FinalCheck);
    assert!(DataDir::acquire(&control.root(), &holder()).is_err());
    drop(handed);
    let expected = installed(&control);
    let root_sync = ("sync", "root");
    let replaced_sync = ("sync", "replaced");
    let staging_sync = ("sync", "staging");
    let mut expected_trace = vec![root_sync, replaced_sync, staging_sync];
    for step in [
        ("out", "blobs"),
        ("out", "repos"),
        ("out", "spool"),
        ("in", "orch.db"),
        ("in", "blobs"),
        ("in", "repos"),
        ("in", "spool"),
        ("in", "generation"),
    ] {
        let (from, to) = if step.0 == "out" {
            (root_sync, replaced_sync)
        } else {
            (staging_sync, root_sync)
        };
        expected_trace.extend([step, from, to]);
    }
    assert_eq!(trace, expected_trace);

    for stop in 0..trace.len() {
        let import = fixture();
        let mut attempted = Vec::new();
        let error = finish_at(
            restart(&import),
            &import.data_home,
            &import.project,
            || {},
            &mut |step| {
                attempted.push(step_name(&import, step));
                if attempted.len() == stop + 1 {
                    return Err(io::Error::other("synthetic stop during transfer"));
                }
                Ok(())
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("synthetic stop during transfer"));
        assert_eq!(attempted, trace[..=stop]);
        assert_eq!(
            fs::read(import.root().join(NAME)).unwrap(),
            import.marker.encode().unwrap()
        );
        let resumed = restart(&import);
        let handed = finish_members(resumed, &import.data_home, &import.project).unwrap();
        assert_eq!(handed.layout.route, Route::FinalCheck);
        drop(handed);
        assert_eq!(installed(&import), expected, "stop {stop}");
    }
}

#[test]
fn changed_reopened_inventory_refuses_before_sync_or_movement() {
    for case in [
        "missing live",
        "moved out",
        "missing staged",
        "unexpected archived",
        "oversized staging",
        "absent staging",
    ] {
        let import = fixture();
        let root = import.root();
        let staging = root.join(STAGING);
        let archived = root
            .join("backups")
            .join(import.marker.common().pre_restore_directory());
        if case == "absent staging" {
            drop(finish_members(restart(&import), &import.data_home, &import.project).unwrap());
        }
        let mut before = None;
        let error = finish_at(
            restart(&import),
            &import.data_home,
            &import.project,
            || {
                match case {
                    "missing live" => {
                        fs::rename(root.join("spool"), import.base.join("aside")).unwrap()
                    }
                    "moved out" => fs::rename(root.join("blobs"), archived.join("blobs")).unwrap(),
                    "missing staged" => {
                        fs::rename(staging.join("spool"), import.base.join("aside")).unwrap()
                    }
                    "unexpected archived" => file(&archived.join("unexpected"), b"extra", 0o600),
                    "oversized staging" => {
                        for index in 0..64 {
                            let extra = staging.join(format!("unexpected-{index}"));
                            file(&extra, b"extra", 0o600);
                        }
                    }
                    "absent staging" => fs::remove_dir(&staging).unwrap(),
                    _ => unreachable!(),
                }
                before = Some(snapshot(&import.base));
            },
            &mut |step| panic!("{case}: transfer acted before refusing: {step:?}"),
        )
        .unwrap_err();
        let reason = if matches!(case, "unexpected archived" | "oversized staging") {
            "scratch inventory has unexpected or changed entries"
        } else {
            "transfer inventory changed after admission"
        };
        assert!(error.to_string().contains(reason), "{case}: {error}");
        assert_eq!(snapshot(&import.base), before.unwrap(), "{case}");

        if case == "absent staging" {
            let mut trace = Vec::new();
            let handed = finish_at(
                restart(&import),
                &import.data_home,
                &import.project,
                || {},
                &mut |step| {
                    trace.push(step_name(&import, step));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(handed.layout.route, Route::FinalCheck);
            assert_eq!(trace, [("sync", "root"), ("sync", "replaced")]);
        }
    }
}

#[test]
fn corrupt_staged_or_installed_members_refuse_without_moving_anything() {
    for (name, live) in [
        (PathBuf::from("orch.db"), false),
        (PathBuf::from("orch.db"), true),
        (blob_path(), false),
        (blob_path(), true),
    ] {
        let import = fixture();
        let root = import.root();
        if live {
            finish_members(restart(&import), &import.data_home, &import.project).unwrap();
        }
        let resumed = restart(&import);
        let path = if live {
            root.join(&name)
        } else {
            root.join(STAGING).join(&name)
        };
        // Keep the length unchanged so the content check must detect the damage.
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();

        let before = snapshot(&import.base);
        let error = finish_at(
            resumed,
            &import.data_home,
            &import.project,
            || {},
            &mut |step| panic!("mutation after damage was present: {step:?}"),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains(if name == blob_path() {
                "does not match its manifest"
            } else {
                "database is not the staged one"
            }),
            "{name:?}, installed={live}: {error}"
        );
        assert_eq!(snapshot(&import.base), before);
    }
}

#[test]
fn final_check_refuses_existing_damage_before_restart_cleanup() {
    let import = fixture();
    let root = import.root();
    drop(finish_members(restart(&import), &import.data_home, &import.project).unwrap());

    let temp = root.join(format!("{NAME}.tmp-{}", "1".repeat(32)));
    file(&temp, b"eligible unread marker temporary", 0o600);
    let blob = root.join(blob_path());
    let repo = root.join("repos/unexpected");
    let spool = root.join("spool/unexpected");
    let mut corrupt = BLOB.to_vec();
    corrupt[0] ^= 1;

    for (path, contents, reason) in [
        (&blob, corrupt.as_slice(), "does not match its manifest"),
        (
            &repo,
            b"unexpected".as_slice(),
            "repos emptiness check failed",
        ),
        (
            &spool,
            b"unexpected".as_slice(),
            "spool emptiness check failed",
        ),
    ] {
        file(path, contents, 0o600);
        let state = || {
            let mut entries = snapshot(&import.base);
            entries.remove(Path::new("data/orch.lock")).unwrap();
            entries
        };
        let before = state();
        let error = resume_at(
            &root,
            &holder(),
            &import.data_home,
            &import.project,
            BootId::current,
            &mut |step| panic!("restart acted before refusing damaged payload: {step:?}"),
        )
        .unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(state(), before);
        if path == &blob {
            file(path, BLOB, 0o600);
        } else {
            fs::remove_file(path).unwrap();
        }
    }

    drop(restart(&import));
    assert!(
        !temp.exists(),
        "a healthy restart removes the eligible temporary"
    );
}
