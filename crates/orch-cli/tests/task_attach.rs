//! `orch task add --attach`: the advertised flag reaches the task service, so
//! the daemon keeps its own copy of the files and the task records their
//! basenames.
//!
//! Every case drives the real binary in a throwaway project with a throwaway
//! `HOME`, `PATH=/usr/bin:/bin` and only the `shell` adapter configured; no
//! scheduler runs, so nothing is dispatched.
//!
//! `task add` is a daemon RPC since S2a-cli, so `Project::new` starts an
//! explicit test daemon on an isolated socket right after `orch init` (see
//! `tests/common/daemon.rs`). `--attach` paths are absolutised by the client
//! (relative to its own cwd) before the request crosses the socket, so the
//! daemon opens an absolute path regardless of its own cwd. The
//! byte-identical and basename assertions below ask the daemon for the stored
//! attachment (`task.attachment.read`) and the stored row (`task.get`), and
//! look where the SQLite daemon writes: the `task_attachments` and `blobs`
//! tables of its database and the objects under `blobs/` of its data
//! directory. Every case compares the whole of that store, so a case that
//! must store nothing fails on any row or object.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use assert_cmd::prelude::*;
use base64::Engine as _;
use orch_client::{ClientError, protocol3::ordinary::OrdinarySession};
use orch_proto::bounded::{BoundedVec, Id, ShortText};
use orch_proto::ops::args::{TaskAttachmentReadArgs, TaskGetArgs, TaskUpdateFieldsArgs};
use orch_proto::path::WirePath;
use orch_proto::v3::key::RequestKey;
use serde_json::Value;

#[path = "common/daemon.rs"]
mod daemon;
use daemon::TestDaemon;

struct Project {
    // Dropped first: the daemon stops before its project directory goes.
    daemon: Option<TestDaemon>,
    dir: tempfile::TempDir,
}

impl Drop for Project {
    fn drop(&mut self) {
        daemon::unregister_project(&self.root());
    }
}

impl Project {
    fn new() -> Self {
        let dir = tempfile::Builder::new()
            .prefix("orch-task-attach-")
            .tempdir()
            .expect("tempdir");
        assert!(
            !dir.path()
                .ancestors()
                .any(|d| d.join(".orchestry").is_dir()),
            "the tmpdir has an .orchestry ancestor; point TMPDIR outside any ORCH project"
        );
        for sub in ["home", "p", "files"] {
            std::fs::create_dir_all(dir.path().join(sub)).expect("scratch dir");
        }
        daemon::switch_fixture::prepare_data_home(&dir.path().join("p"));
        let mut project = Project { daemon: None, dir };
        success(
            project
                .orch()
                .args(["init", "--name", "attach", "--adapter", "shell"]),
        );
        // `task add` is a daemon RPC: the explicit test daemon runs before
        // any seeding command issues.
        let daemon = TestDaemon::start(&project.root(), &project.dir.path().join("home"));
        daemon::register_project(&project.root(), &daemon);
        project.daemon = Some(daemon);
        project
    }

    fn root(&self) -> PathBuf {
        self.dir.path().join("p")
    }

    /// A source file outside the project, so a copy is distinguishable from
    /// the original.
    fn source(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.dir.path().join("files").join(name);
        std::fs::write(&path, bytes).expect("write source file");
        path
    }

    fn orch(&self) -> Command {
        let mut command = Command::cargo_bin("orch").expect("the orch binary");
        command
            .current_dir(self.root())
            .env("HOME", self.dir.path().join("home"))
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                self.dir.path().join("home/global.yml"),
            )
            .env("NO_COLOR", "1")
            .env("PATH", "/usr/bin:/bin")
            .env_remove("RUST_LOG")
            .env_remove("ORCHESTRY_DEBUG");
        daemon::switch_fixture::apply_paths(&mut command, &self.root());
        daemon::apply_for(&self.root(), &mut command);
        command
    }

    fn json(&self, args: &[&str]) -> Value {
        let output = success(self.orch().args(args).arg("--json"));
        serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
            panic!(
                "stdout is not JSON ({e}):\n{}",
                String::from_utf8_lossy(&output.stdout)
            )
        })
    }

    fn client<T>(&self, request: impl AsyncFnOnce(&mut OrdinarySession) -> T) -> T {
        let daemon = self.daemon.as_ref().expect("project daemon");
        daemon::native::with_client(&self.root(), daemon.socket(), request)
    }

    /// The bytes the daemon keeps for the attachment `name`.
    fn stored_attachment(&self, task_id: &str, name: &str) -> Vec<u8> {
        let args = TaskAttachmentReadArgs {
            task_id: Id::new(task_id).expect("task id"),
            filename: Id::new(name).expect("attachment name"),
        };
        let reply = self.client(async |client| {
            client
                .task_attachment_read(args)
                .await
                .expect("stored attachment")
        });
        assert_eq!(reply.filename, name);
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&reply.data_base64)
            .expect("attachment reply is base64");
        assert_eq!(reply.size, bytes.len() as u64);
        bytes
    }

    /// The stored task with its revision.
    fn stored_task(&self, task_id: &str) -> Value {
        let args = TaskGetArgs {
            id: Id::new(task_id).expect("task id"),
        };
        let row = self.client(async |client| client.task_get(args).await.expect("stored task"));
        serde_json::json!(row)
    }

    /// The attachment rows of the daemon's database and every file below
    /// `blobs/` of its data directory, with the digest of its content.
    fn attachment_store(&self) -> Value {
        const DUMP: &str = r#"
import base64, hashlib, json, pathlib, sqlite3, sys
data = pathlib.Path(sys.argv[1])
db = sqlite3.connect(data / "orch.db", timeout=5)
blobs = data / "blobs"
files = []
for path in sorted(blobs.rglob("*")):
    if path.is_dir() and not path.is_symlink():
        continue
    body = path.read_bytes()
    files.append([str(path.relative_to(blobs)), hashlib.sha256(body).hexdigest(),
                  base64.b64encode(body).decode()])
print(json.dumps({
    "attachments": [list(row) for row in db.execute(
        "SELECT task_id, name, sha256 FROM task_attachments")],
    "blobs": [list(row) for row in db.execute(
        "SELECT sha256, size, storage_location FROM blobs")],
    "files": files,
}))
"#;
        let output = success(
            Command::new("/usr/bin/python3")
                .env_clear()
                .args(["-I", "-c", DUMP])
                .arg(daemon::native::data_dir(&self.root())),
        );
        serde_json::from_slice(&output.stdout).expect("attachment store is JSON")
    }

    /// The daemon's store holds exactly the attachments `attached` (task, name,
    /// bytes), each with its blob row and object. An object of `unnamed` may be
    /// there too, with no row: a request refused at a later source leaves what
    /// it had published for the sweep. 1.0's attachment directory is not used.
    fn assert_attachment_store(&self, attached: &[(&str, &str, &[u8])], unnamed: &[&[u8]]) {
        let store = self.attachment_store();
        let text = |value: &Value| value.as_str().expect("a string column").to_owned();
        let mut objects: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for file in store["files"].as_array().expect("files") {
            let digest = text(&file[1]);
            assert_eq!(
                text(&file[0]),
                format!("sha256/{}/{}/{digest}", &digest[..2], &digest[2..4]),
                "a file below blobs/ that is not an object named by its content"
            );
            let body = base64::engine::general_purpose::STANDARD
                .decode(text(&file[2]))
                .expect("object bytes are base64");
            objects.insert(digest, body);
        }
        let digest_of = |bytes: &[u8]| {
            objects
                .iter()
                .find(|(_, body)| body.as_slice() == bytes)
                .map(|(digest, _)| digest.clone())
                .unwrap_or_else(|| panic!("no object holds {bytes:?}: {store:#}"))
        };
        let mut rows = BTreeSet::new();
        let mut blobs = BTreeSet::new();
        for (task, name, bytes) in attached {
            let digest = digest_of(bytes);
            rows.insert(serde_json::json!([task, name, digest]).to_string());
            blobs.insert(serde_json::json!([digest, bytes.len(), "disk"]).to_string());
        }
        for (table, expected) in [("attachments", rows), ("blobs", blobs)] {
            let found = store[table].as_array().expect("rows");
            assert_eq!(found.len(), expected.len(), "{table}: {store:#}");
            let found: BTreeSet<String> = found.iter().map(Value::to_string).collect();
            assert_eq!(found, expected, "{table}: {store:#}");
        }
        for body in objects.values() {
            assert!(
                attached
                    .iter()
                    .map(|(_, _, bytes)| *bytes)
                    .chain(unnamed.iter().copied())
                    .any(|bytes| bytes == body.as_slice()),
                "an object nobody asked for: {store:#}"
            );
        }
        assert!(
            !self.root().join(".orchestry/attachments").exists(),
            "1.0's attachment directory was written"
        );
    }

    fn task_count(&self) -> usize {
        self.json(&["task", "list"])
            .as_array()
            .expect("task list is an array")
            .len()
    }
}

fn success(command: &mut Command) -> Output {
    let output = command.output().expect("run orch");
    assert!(
        output.status.success(),
        "{command:?} exited {:?}\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn arg(path: &Path) -> &str {
    path.to_str().expect("a UTF-8 temp path")
}

fn names(value: &Value) -> Vec<&str> {
    value["attachments"]
        .as_array()
        .unwrap_or_else(|| panic!("no attachments array in {value:#}"))
        .iter()
        .map(|name| name.as_str().expect("attachment name is a string"))
        .collect()
}

#[test]
fn an_absolute_existing_file_is_copied_and_referenced_by_the_task() {
    let project = Project::new();
    let bytes = b"owned attachment fixture\n\x00\xff binary tail";
    let source = project.source("attachment.txt", bytes);

    let created = project.json(&["task", "add", "with file", "--attach", arg(&source)]);
    let id = created["id"].as_str().expect("an id").to_owned();

    assert_eq!(names(&created), ["attachment.txt"], "add --json");
    assert_eq!(
        names(&project.json(&["task", "show", &id])),
        ["attachment.txt"],
        "show --json"
    );
    let row = project.stored_task(&id);
    assert_eq!(names(&row), ["attachment.txt"], "stored row");
    assert!(row["revision"].is_u64(), "stored row revision: {row:#}");
    assert_eq!(project.stored_attachment(&id, "attachment.txt"), bytes);
    project.assert_attachment_store(&[(&id, "attachment.txt", bytes)], &[]);
    // A copy, not a move.
    assert_eq!(std::fs::read(&source).expect("source kept"), bytes);
    // A copy, not a reference to the source.
    std::fs::write(&source, b"rewritten").expect("rewrite source");
    assert_eq!(project.stored_attachment(&id, "attachment.txt"), bytes);
}

#[test]
fn several_comma_separated_paths_are_all_attached_in_order() {
    let project = Project::new();
    let first = project.source("spec.md", b"# spec\n");
    // Relative paths resolve against the directory the command runs in.
    std::fs::write(project.root().join("shot.png"), b"\x89PNG fake").expect("write");

    let created = project.json(&[
        "task",
        "add",
        "two files",
        "--attach",
        &format!("{} , shot.png", arg(&first)),
    ]);
    let id = created["id"].as_str().expect("an id");

    assert_eq!(names(&created), ["spec.md", "shot.png"]);
    assert_eq!(project.stored_attachment(id, "spec.md"), b"# spec\n");
    assert_eq!(project.stored_attachment(id, "shot.png"), b"\x89PNG fake");
    project.assert_attachment_store(
        &[
            (id, "spec.md", b"# spec\n"),
            (id, "shot.png", b"\x89PNG fake"),
        ],
        &[],
    );
}

#[test]
fn a_missing_file_fails_with_exit_2_and_creates_no_task() {
    let project = Project::new();
    let present = project.source("present.txt", b"here");
    let missing = project.dir.path().join("files/missing.txt");

    let output = project
        .orch()
        .args([
            "task",
            "add",
            "half missing",
            "--attach",
            &format!("{},{}", arg(&present), arg(&missing)),
        ])
        .output()
        .expect("run orch");

    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!("Attachment file not found: {}", missing.display())),
        "stderr: {stderr}"
    );
    assert_eq!(project.task_count(), 0, "no task is saved");
    project.assert_attachment_store(&[], &[b"here"]);
}

#[test]
fn a_directory_source_fails_with_exit_2_without_saving_or_copying_anything() {
    let project = Project::new();
    let present = project.source("present.txt", b"present");
    let directory = project.dir.path().join("files/directory");
    std::fs::create_dir(&directory).unwrap();

    let output = project
        .orch()
        .args([
            "task",
            "add",
            "not a regular file",
            "--attach",
            &format!("{},{}", arg(&present), arg(&directory)),
        ])
        .output()
        .expect("run orch");

    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(arg(&directory)), "stderr: {stderr}");
    assert_eq!(project.task_count(), 0);
    project.assert_attachment_store(&[], &[b"present"]);
}

#[test]
fn duplicate_basenames_fail_with_exit_2_without_saving_or_overwriting_files() {
    let project = Project::new();
    let first = project.source("same.txt", b"first");
    let other = project.dir.path().join("other");
    std::fs::create_dir(&other).unwrap();
    let second = other.join("same.txt");
    std::fs::write(&second, b"second").unwrap();

    let output = project
        .orch()
        .args([
            "task",
            "add",
            "colliding names",
            "--attach",
            &format!("{},{}", arg(&first), arg(&second)),
        ])
        .output()
        .expect("run orch");

    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("same.txt"), "stderr: {stderr}");
    assert_eq!(project.task_count(), 0);
    // Rejected before any source is stored.
    project.assert_attachment_store(&[], &[]);
    assert_eq!(std::fs::read(&first).unwrap(), b"first");
    assert_eq!(std::fs::read(&second).unwrap(), b"second");
}

#[test]
fn case_variant_basenames_fail_with_exit_2_without_saving_or_copying_anything() {
    let project = Project::new();
    let first = project.source("Report.txt", b"first");
    let other = project.dir.path().join("other");
    std::fs::create_dir(&other).unwrap();
    let second = other.join("report.txt");
    std::fs::write(&second, b"second").unwrap();

    let output = project
        .orch()
        .args([
            "task",
            "add",
            "case variant names",
            "--attach",
            &format!("{},{}", arg(&first), arg(&second)),
        ])
        .output()
        .expect("run orch");

    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!(
            "Duplicate attachment name: report.txt ({}, {})",
            first.display(),
            second.display()
        )),
        "stderr: {stderr}"
    );
    assert_eq!(project.task_count(), 0);
    // Rejected before any source is stored.
    project.assert_attachment_store(&[], &[]);
    assert_eq!(std::fs::read(&first).unwrap(), b"first");
    assert_eq!(std::fs::read(&second).unwrap(), b"second");
}

#[test]
#[cfg(unix)]
fn a_fifo_source_is_rejected_with_exit_2_without_waiting_for_a_writer() {
    let project = Project::new();
    let fifo = project.dir.path().join("files/source.fifo");
    success(
        Command::new("/usr/bin/mkfifo")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .arg(&fifo),
    );

    let mut command = assert_cmd::Command::from_std(project.orch());
    // Kill and reap the child if regular-file validation regresses: opening
    // this FIFO for copying would otherwise wait forever for a writer.
    let output = command
        .timeout(std::time::Duration::from_secs(5))
        .args(["task", "add", "fifo", "--attach", arg(&fifo)])
        .output()
        .expect("run bounded orch");

    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(arg(&fifo)), "stderr: {stderr}");
    assert_eq!(project.task_count(), 0);
    project.assert_attachment_store(&[], &[]);
}

// The CLI deliberately exposes attachments as read-only on task update.
// Append through the daemon's typed client, with real CLI creation and
// observation.
#[test]
fn an_append_collision_returns_exit_2_and_preserves_cli_visible_task_and_bytes() {
    let project = Project::new();
    let original = project.source("same.txt", b"original");
    let created = project.json(&["task", "add", "original", "--attach", arg(&original)]);
    let id = created["id"].as_str().expect("an id");
    let before = project.stored_task(id);
    std::fs::write(&original, b"replacement").expect("rewrite source");
    let args = TaskUpdateFieldsArgs {
        id: Id::new(id).expect("task id"),
        title: Some(ShortText::new("must not be saved").expect("title")),
        description: None,
        priority: None,
        labels: None,
        attachments: Some(
            BoundedVec::new(vec![WirePath::new(original).expect("source path")])
                .expect("one attachment"),
        ),
    };
    let key = RequestKey::new("task-attach-append-collision").expect("request key");
    let refusal = project.client(async |client| {
        client
            .task_update_fields(args, key, None)
            .await
            .map(drop)
            .expect_err("append collision must be rejected")
    });
    let ClientError::Remote(body) = refusal else {
        panic!("expected the daemon's refusal: {refusal}");
    };
    assert_eq!(body.exit_code, 2);
    assert_eq!(body.message.as_str(), "Attachment already exists: same.txt");
    assert_eq!(project.stored_attachment(id, "same.txt"), b"original");
    project.assert_attachment_store(&[(id, "same.txt", b"original")], &[]);
    assert_eq!(project.stored_task(id), before);
    assert_eq!(project.json(&["task", "show", id]), created);
}

#[test]
fn without_attach_the_task_has_no_attachments_field() {
    let project = Project::new();
    let created = project.json(&["task", "add", "plain"]);
    assert!(created.get("attachments").is_none(), "{created:#}");
}
