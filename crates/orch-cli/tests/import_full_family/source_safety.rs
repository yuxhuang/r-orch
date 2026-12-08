//! Actual libc read and free-space failures, confined to synthetic child processes.
use super::{attachments, task_staging::command};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Command,
};

fn put(root: &Path, path: &str, value: Value) {
    let path = root.join("source/.orchestry").join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
}
fn fixture() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    attachments::source(root.path());
    let t = "2025-01-01T00:00:00.000Z";
    put(
        root.path(),
        "agents/a.yml",
        json!({"id":"a","name":"a","adapter":"shell","status":"idle","config":{"approval_policy":"manual"},"stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}}),
    );
    put(
        root.path(),
        "goals/g.yml",
        json!({"id":"g","title":"g","description":"goal","status":"active","created_at":t,"updated_at":t}),
    );
    put(
        root.path(),
        "teams/team.yml",
        json!({"id":"team","name":"team","status":"active","members":[],"task_pool":[],"lead_agent_id":"a","created_at":t,"updated_at":t,"config":{"auto_claim":false}}),
    );
    put(
        root.path(),
        "messages/m.json",
        json!({"id":"m","channel":"broadcast","from_agent_id":"a","subject":"s","body":"m","status":"pending","created_at":t}),
    );
    put(
        root.path(),
        "context/c.json",
        json!({"key":"c","value":"context","created_at":t,"updated_at":t}),
    );
    put(
        root.path(),
        "runs/run_full.json",
        json!({"id":"run_full","task_id":"attached","agent_id":"a","attempt":1,"status":"succeeded","started_at":t,"workspace_path":"/not/opened","prompt":"prompt"}),
    );
    put(
        root.path(),
        "state.json",
        json!({"onboardingCompleted":true}),
    );
    put(
        root.path(),
        "config.yml",
        json!({"scheduling":{"max_concurrent_agents":2}}),
    );
    let base = root.path().join("source/.orchestry");
    fs::create_dir_all(base.join("templates")).unwrap();
    fs::write(base.join("templates/a.md"), "first template").unwrap();
    fs::write(base.join("templates/z.md"), "later template").unwrap();
    fs::write(
        base.join("runs/run_full.jsonl"),
        b"{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":null}\n".repeat(3000),
    )
    .unwrap();
    root
}

pub(super) type Snapshot = BTreeMap<PathBuf, (String, Vec<i128>)>;
pub(super) fn source_snapshot(root: &Path) -> Snapshot {
    fn walk(base: &Path, path: &Path, out: &mut Snapshot) {
        let kind = fs::symlink_metadata(path).unwrap().file_type();
        let mut bytes = Vec::new();
        if kind.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                walk(base, &entry.unwrap().path(), out);
            }
        } else if kind.is_file() {
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(nix::libc::O_NOATIME | nix::libc::O_NOFOLLOW)
                .open(path)
                .unwrap()
                .read_to_end(&mut bytes)
                .unwrap();
        }
        let m = fs::symlink_metadata(path).unwrap();
        out.insert(
            path.strip_prefix(base).unwrap().into(),
            (
                format!("{:x}", Sha256::digest(bytes)),
                vec![
                    m.dev() as i128,
                    m.ino() as i128,
                    m.mode() as i128,
                    m.nlink() as i128,
                    m.uid() as i128,
                    m.gid() as i128,
                    m.size() as i128,
                    m.mtime() as i128,
                    m.mtime_nsec() as i128,
                    m.ctime() as i128,
                    m.ctime_nsec() as i128,
                ],
            ),
        );
    }
    let base = root.join("source");
    let mut out = BTreeMap::new();
    walk(&base, &base.join(".orchestry"), &mut out);
    out
}

// Issue 567: the snapshot helper must record every write-time field on its own.
// Dropping mtime, mtime_nsec, ctime or ctime_nsec used to leave every importer
// test green, because the importers only ever make an allowed access-time
// change. The expectation comes from an independent stat, in the helper's
// documented slot order (device, inode, mode, links, uid, gid, size, mtime,
// mtime_nsec, ctime, ctime_nsec); the settable modification time gets distinct
// seconds and subseconds so no two slots can alias.
#[test]
fn snapshot_records_each_write_time_field_in_its_own_slot() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime};
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("source/.orchestry/payload");
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, b"x").unwrap();
    fs::File::open(&file)
        .unwrap()
        .set_times(
            fs::FileTimes::new()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::new(1_000_000_001, 123_456_789)),
        )
        .unwrap();
    let m = fs::symlink_metadata(&file).unwrap();
    let expected: Vec<i128> = vec![
        m.dev() as i128,
        m.ino() as i128,
        m.mode() as i128,
        m.nlink() as i128,
        m.uid() as i128,
        m.gid() as i128,
        m.size() as i128,
        1_000_000_001,
        123_456_789,
        m.ctime() as i128,
        m.ctime_nsec() as i128,
    ];
    assert_eq!(
        source_snapshot(root.path())[Path::new(".orchestry/payload")]
            .1
            .clone(),
        expected
    );
}

// A write-time change must surface in its own slot: modification seconds and
// subseconds move one at a time, and a change-time-only inode change (the same
// mode applied again) must reach the snapshot too.
#[test]
fn snapshot_reports_modification_and_change_time_changes_in_their_own_slots() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, Instant, SystemTime};
    const MTIME: usize = 7;
    const MTIME_NSEC: usize = 8;
    const CTIME: usize = 9;
    const CTIME_NSEC: usize = 10;
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("source/.orchestry/payload");
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, b"x").unwrap();
    let set_mtime = |secs: u64, nanos: u32| {
        fs::File::open(&file)
            .unwrap()
            .set_times(
                fs::FileTimes::new()
                    .set_modified(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos)),
            )
            .unwrap();
    };
    let slots = || {
        source_snapshot(root.path())[Path::new(".orchestry/payload")]
            .1
            .clone()
    };
    let changed = |before: &[i128], after: &[i128]| -> Vec<usize> {
        assert_eq!(before.len(), after.len(), "snapshot slot count changed");
        (0..before.len())
            .filter(|&i| before[i] != after[i])
            .collect()
    };
    set_mtime(1_000_000_000, 5);
    let base = slots();
    set_mtime(1_000_000_001, 5);
    let seconds = slots();
    assert!(
        changed(&base, &seconds).contains(&MTIME),
        "a modification-time seconds change is not recorded"
    );
    assert!(!changed(&base, &seconds).contains(&MTIME_NSEC));
    set_mtime(1_000_000_001, 6);
    let subseconds = slots();
    assert!(
        changed(&seconds, &subseconds).contains(&MTIME_NSEC),
        "a modification-time subsecond change is not recorded"
    );
    assert!(!changed(&seconds, &subseconds).contains(&MTIME));
    // Re-applying the same mode moves only the inode change time. A coarse
    // kernel clock can give two quick changes one timestamp, so repeat the
    // change (no sleep) until the change time moves.
    let mode = fs::metadata(&file).unwrap().permissions();
    let before = fs::symlink_metadata(&file).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        fs::set_permissions(&file, mode.clone()).unwrap();
        let now = fs::symlink_metadata(&file).unwrap();
        if (now.ctime(), now.ctime_nsec()) != (before.ctime(), before.ctime_nsec()) {
            break;
        }
        assert!(Instant::now() < deadline, "change time never advanced");
    }
    let moved = changed(&subseconds, &slots());
    assert!(
        !moved.is_empty(),
        "a change-time-only inode change is not recorded"
    );
    assert!(
        moved.iter().all(|slot| [CTIME, CTIME_NSEC].contains(slot)),
        "only change-time slots may move, moved {moved:?}"
    );
}
pub(super) fn observe(root: &Path, destination: &str) -> Value {
    let output = Command::new("python3").env_clear().args(["-I","-c",r#"
import sqlite3,json,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
s={}
for table in ['tasks','task_details','task_labels','task_scopes','task_dependencies','task_blob_refs','agents','goals','teams','messages','context_entries','runs','entity_details','entity_blob_refs','run_events','run_event_gaps','task_attachments','retry_queue','retry_blob_refs','counters','task_epochs','project_config','templates','blobs','import_manifest','daemon_config','leases','intents']:
 rows=[dict(r) for r in c.execute('SELECT * FROM '+table)]
 for row in rows:
  if table=='import_manifest':row.pop('imported_at',None)
  if table=='blobs':row.pop('created_at',None);row.pop('unreferenced_since',None)
 rows.sort(key=lambda r:json.dumps(r,sort_keys=True));s[table]=rows
print(json.dumps(s))
"#]).arg(root.join(destination).join("orch.db")).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
fn same(left: &Value, right: &Value, context: &str, cross_destination: bool) {
    for (table, rows) in left.as_object().unwrap() {
        let other = right[table].as_array().unwrap();
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), other.len(), "{context}: {table} row count");
        for (index, (a, b)) in rows.iter().zip(other).enumerate() {
            if cross_destination && table == "daemon_config" && a["key"] == "lineage" {
                // Fresh destinations have distinct random lineages. Unchanged
                // replay on one destination still compares the exact value.
                assert_eq!(a["key"], b["key"]);
                assert_eq!(a["revision"], b["revision"]);
            } else if cross_destination
                && table == "daemon_config"
                && a["key"].as_str().unwrap().starts_with("import-complete:")
            {
                let mut left: Value = serde_json::from_str(a["value"].as_str().unwrap()).unwrap();
                let mut right: Value = serde_json::from_str(b["value"].as_str().unwrap()).unwrap();
                left.as_object_mut().unwrap().remove("completed_at");
                right.as_object_mut().unwrap().remove("completed_at");
                assert_eq!(left, right, "{context}: completion binding");
                assert_eq!(a["revision"], b["revision"]);
            } else {
                assert_eq!(a, b, "{context}: {table} row {index}");
            }
        }
    }
}
fn execute(root: &Path, destination: &str, resume: bool) -> Value {
    let output = command(root, destination, resume)
        .env_remove("RUST_LOG")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
fn shim(root: &Path) -> PathBuf {
    let source = root.join("fault.c");
    let library = root.join("fault.so");
    fs::write(&source, r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
static ssize_t (*real_read)(int,void*,size_t);
static int (*real_space)(int,struct statvfs*);
static unsigned int reads, spaces;
static int record_published;
int linkat(int a,const char *b,int c,const char *d,int e) {
 int (*call)(int,const char*,int,const char*,int)=dlsym(RTLD_NEXT,"linkat");
 int result=call(a,b,c,d,e);
 if(result==0 && strlen(d)==64 && strspn(d,"0123456789abcdef")==64)record_published=1;
 return result;
}
__attribute__((constructor)) static void initialize(void) {
 real_read=dlsym(RTLD_NEXT,"read"); real_space=dlsym(RTLD_NEXT,"fstatvfs");
}
static int same(int fd,const char *path) {
 struct stat a,b;return path && fstat(fd,&a)==0 && stat(path,&b)==0 && a.st_dev==b.st_dev && a.st_ino==b.st_ino;
}
static void marker(const char *name,unsigned int count) {
 const char *path=getenv(name);if(!path)return;
 int fd=open(path,O_WRONLY|O_CREAT|O_TRUNC,0600);if(fd>=0){char s[32];int n=snprintf(s,sizeof s,"%u",count);if(n>0)(void)write(fd,s,(size_t)n);close(fd);}
}
ssize_t read(int fd,void *buffer,size_t size) {
 if(same(fd,getenv("IMPORT_FAULT_FILE"))) {
  off_t offset=lseek(fd,0,SEEK_CUR);
  if(offset==0)__sync_add_and_fetch(&reads,1);
  const char *pass=getenv("IMPORT_FAULT_PASS"),*after=getenv("IMPORT_FAULT_OFFSET");
  if(pass && reads==(unsigned int)atoi(pass) && offset>=(after?atoll(after):0)) {
   marker("IMPORT_FAULT_MARKER",reads);errno=EIO;return -1;
  }
 }
 return real_read(fd,buffer,size);
}
int fstatvfs(int fd,struct statvfs *space) {
 int result=real_space(fd,space);
 if(result==0 && same(fd,getenv("IMPORT_FLOOR_DIR"))) {
  unsigned int count=__sync_add_and_fetch(&spaces,1);marker("IMPORT_FLOOR_COUNT",count);
  const char *after=getenv("IMPORT_FLOOR_AFTER");
  const char *attachment_pass=getenv("IMPORT_FLOOR_ATTACHMENT_PASS");
  if((attachment_pass && reads>=(unsigned int)atoi(attachment_pass)) || (after && count>=(unsigned int)atoi(after)) || (getenv("IMPORT_FLOOR_AFTER_RECORD") && record_published)){space->f_bavail=0;space->f_bfree=0;marker("IMPORT_FAULT_MARKER",count);}
 }
 return result;
}
"#).unwrap();
    let output = Command::new("cc")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
        .arg(source)
        .args(["-ldl", "-o"])
        .arg(&library)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    library
}

#[test]
fn terminal_source_eio_across_families_preserves_exact_prefix_and_resumes() {
    for (file, pass, offset) in [
        ("templates/z.md", 3, 0),
        ("agents/a.yml", 3, 0),
        ("context/c.json", 3, 0),
        ("goals/g.yml", 3, 0),
        ("messages/m.json", 3, 0),
        ("runs/run_full.json", 3, 0),
        ("tasks/attached.yml", 3, 0),
        ("teams/team.yml", 3, 0),
        ("state.json", 5, 0),
        ("config.yml", 21, 0),
        ("runs/run_full.jsonl", 3, 65536),
        ("attachments/attached/bytes.bin", 3, 0),
    ] {
        let root = fixture();
        let before = source_snapshot(root.path());
        let library = shim(root.path());
        let marker = root.path().join("faulted");
        let output = command(root.path(), "data", false)
            .env("LD_PRELOAD", library)
            .env(
                "IMPORT_FAULT_FILE",
                root.path().join("source/.orchestry").join(file),
            )
            .env("IMPORT_FAULT_PASS", pass.to_string())
            .env("IMPORT_FAULT_OFFSET", offset.to_string())
            .env("IMPORT_FAULT_MARKER", &marker)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{file}: {output:?}");
        assert!(
            marker.exists(),
            "{file}: real read fault not reached: {output:?}"
        );
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(result["imported"].as_u64().unwrap() > 0, "{file}: {result}");
        assert_eq!(result["unfinished"], true);
        assert!(
            !result["detail"]
                .as_str()
                .unwrap()
                .contains("supported native rows retained"),
            "{file}: failure was swallowed"
        );
        assert_eq!(source_snapshot(root.path()), before, "{file}");
        let partial = observe(root.path(), "data");
        assert!(
            !partial["import_manifest"].as_array().unwrap().is_empty(),
            "{file}"
        );
        if file.ends_with(".jsonl") {
            let events = partial["run_events"].as_array().unwrap();
            assert!((64..3000).contains(&events.len()));
            let mut sequences: Vec<_> = events
                .iter()
                .map(|event| event["seq"].as_u64().unwrap())
                .collect();
            sequences.sort();
            assert_eq!(sequences, (1..=events.len() as u64).collect::<Vec<_>>());
        }
        execute(root.path(), "data", true);
        let resumed = observe(root.path(), "data");
        execute(root.path(), "data", true);
        same(
            &observe(root.path(), "data"),
            &resumed,
            &format!("{file}: unchanged replay"),
            false,
        );
        fs::remove_file(root.path().join("source/.orch-project")).unwrap();
        execute(root.path(), "fresh", false);
        same(
            &observe(root.path(), "fresh"),
            &resumed,
            &format!("{file}: resumed versus fresh"),
            true,
        );
        assert_eq!(source_snapshot(root.path()), before, "{file}");
        println!("terminal EIO verified: source={file} pass={pass} offset={offset}");
    }
}

#[test]
fn injected_floor_is_checked_per_batch_and_refuses_before_last_attachment() {
    let root = fixture();
    let library = shim(root.path());
    let count = root.path().join("space-count");
    let before = source_snapshot(root.path());
    let output = command(root.path(), "baseline", false)
        .env("LD_PRELOAD", &library)
        .env("IMPORT_FLOOR_DIR", root.path().join("baseline"))
        .env("IMPORT_FLOOR_COUNT", &count)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let checks: u64 = fs::read_to_string(&count).unwrap().parse().unwrap();
    assert!(checks >= 2 * (3000u64.div_ceil(64)) * 2 + 4, "{checks}");
    println!("integrated data-disk checks: {checks}");
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    let marker = root.path().join("floor-refused");
    let output = command(root.path(), "data", false)
        .env("LD_PRELOAD", &library)
        .env("IMPORT_FLOOR_DIR", root.path().join("data"))
        // Observe the attachment's third read (preflight, cold validation,
        // then writing). Later fixed-point checks must not move this fault.
        .env(
            "IMPORT_FAULT_FILE",
            root.path()
                .join("source/.orchestry/attachments/attached/bytes.bin"),
        )
        .env("IMPORT_FLOOR_ATTACHMENT_PASS", "3")
        .env("IMPORT_FAULT_MARKER", &marker)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(marker.exists(), "{output:?}");
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        result["detail"]
            .as_str()
            .unwrap()
            .contains("disk below floor"),
        "{result}"
    );
    assert!(
        observe(root.path(), "data")["task_attachments"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    execute(root.path(), "data", true);
    same(
        &observe(root.path(), "data"),
        &observe(root.path(), "baseline"),
        "floor resume",
        true,
    );
    assert_eq!(source_snapshot(root.path()), before);
}

#[test]
fn disk_floor_after_record_publication_retains_unfinished_import() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join("source/.orchestry")).unwrap();
    let before = source_snapshot(root.path());
    let library = shim(root.path());
    let marker = root.path().join("final-floor-refused");
    let output = command(root.path(), "data", false)
        .env("LD_PRELOAD", library)
        .env("IMPORT_FLOOR_DIR", root.path().join("data"))
        .env("IMPORT_FLOOR_AFTER_RECORD", "1")
        .env("IMPORT_FAULT_MARKER", &marker)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        marker.exists(),
        "final floor check was not reached: {output:?}"
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["unfinished"], true);
    assert!(
        report["detail"]
            .as_str()
            .unwrap()
            .contains("disk below floor")
    );
    assert!(!root.path().join("source/.orch-project").exists());
    assert_eq!(
        fs::read_dir(root.path().join("data-home/projects"))
            .unwrap()
            .count(),
        1
    );
    let partial = observe(root.path(), "data");
    let config = partial["daemon_config"].as_array().unwrap();
    assert!(
        config
            .iter()
            .any(|row| row["key"].as_str().unwrap().starts_with("import:"))
    );
    assert!(
        !config
            .iter()
            .any(|row| row["key"].as_str().unwrap().starts_with("import-complete:"))
    );
    assert!(
        !partial["import_manifest"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["entity"] == "legacy_file_v1")
    );
    execute(root.path(), "data", true);
    let completed = observe(root.path(), "data");
    assert!(
        completed["daemon_config"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["key"].as_str().unwrap().starts_with("import-complete:"))
    );
    let policy = completed["project_config"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["key"] == "preapproval")
        .unwrap();
    assert_eq!(policy["value"], "false");
    assert_eq!(policy["revision"], 1);
    execute(root.path(), "data", true);
    same(
        &observe(root.path(), "data"),
        &completed,
        "final-floor replay",
        false,
    );
    assert_eq!(source_snapshot(root.path()), before);
}
